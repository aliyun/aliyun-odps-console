"""Results command registration and handlers."""

from __future__ import annotations

import argparse
import csv
import json
import os
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import TYPE_CHECKING, Any, TextIO

from ..commands.layout import public_name
from ..commands.options import _is_job_diagnosis_stream, _requested_query_mode
from ..exceptions import ErrorPayload, ValidationError
from ..models import AgentHints, Envelope, action, suggested_action_is_safe
from ..state.files import publish_new_output as _publish_new_output
from .rendering import emit_json, emit_ndjson, render_key_values, render_table

if TYPE_CHECKING:
    pass


class _OutputFormatError(ValidationError):
    """The requested presentation cannot represent this command's result."""

    error_code = "OUTPUT_FORMAT_ERROR"
    exit_code = 2
    recoverable = True


def _is_json_mode(args: argparse.Namespace) -> bool:
    """True when the user asked for JSON output, via either --format json or --json."""
    explicit_format = getattr(args, "format", None)
    if explicit_format is not None:
        return explicit_format == "json"
    return bool(getattr(args, "json", False))


def _requested_record_format(args: argparse.Namespace) -> str | None:
    """Return the explicitly requested record-stream format, if any."""
    output_format = getattr(args, "format", None)
    return output_format if output_format in {"csv", "ndjson"} else None


def _emit_envelope(
    envelope: Envelope,
    *,
    args: argparse.Namespace,
    stdout: TextIO,
    default_format: str,
) -> None:
    _set_envelope_exit_code(envelope, args)

    fmt = getattr(args, "format", None)

    # --json flag is shorthand for --format json
    if not fmt and getattr(args, "json", False):
        fmt = "json"

    fmt = fmt or default_format

    if fmt == "json":
        emit_json(envelope.to_dict(), stdout)
        return
    if fmt == "markdown":
        from .rendering import render_markdown
        stdout.write(render_markdown(envelope) + "\n")
        return
    if fmt == "brief":
        from .rendering import render_brief
        stdout.write(render_brief(envelope) + "\n")
        return
    if fmt in {"csv", "ndjson"}:
        _emit_record_format(envelope, fmt, stdout)
        return

    # Default: human-readable table/text
    stdout.write(_render_human(envelope) + "\n")


def _set_envelope_exit_code(envelope: Envelope, args: argparse.Namespace) -> None:
    """Propagate failure-envelope exit status for every output mode."""
    # Stash exit code for run() to surface — failure envelopes built directly
    # in a handler (e.g., JSON parse error in `meta semantic set`) used to
    # silently exit 0 because run() only inspected raised exceptions. Now
    # any failure status propagates as a non-zero exit.
    if envelope.status == "failure":
        # Pull exit code from the originating exception via ErrorPayload.exit_code.
        # Default 1 when payload is None or hand-built without an override.
        args._envelope_exit_code = getattr(envelope.error, "exit_code", 1) or 1


def _first_lines(value: object, count: int) -> str:
    """Collapse a multi-line excerpt into a bounded single line for table cells."""
    lines = [line.strip() for line in str(value or "").splitlines() if line.strip()]
    if not lines:
        return ""
    kept = " / ".join(lines[:count])
    return kept + (" …" if len(lines) > count else "")


def _render_human(envelope: Envelope) -> str:
    command = envelope.command
    data = envelope.data if isinstance(envelope.data, dict) else {}
    metadata = envelope.metadata if isinstance(envelope.metadata, dict) else {}

    # A failure envelope is authoritative regardless of command-specific data
    # shape. Render it before touching result rows so a lost connection or
    # remote job failure cannot be rewritten as an INTERNAL_ERROR or a
    # misleading "(no rows)" response.
    if envelope.error is not None:
        from .rendering import render_error

        error = envelope.error
        sections = [render_error(error.code, error.message, error.suggestion)]
        details: dict[str, Any] = {"status": envelope.status}
        job_id = data.get("job_id") or metadata.get("job_id") or error.instance_id
        logview = metadata.get("logview") or error.logview
        if job_id:
            details["job_id"] = job_id
        if metadata.get("project"):
            details["project"] = metadata["project"]
        if logview:
            from ..contracts.logview import sanitize_logview_url

            details["logview"] = sanitize_logview_url(logview, include_access_token=True)
        if error.context:
            details["context"] = error.context
        sections.append(render_key_values(details))
        if error.recovery_steps:
            sections.append(
                "Recovery steps:\n"
                + "\n".join(f"- {step}" for step in error.recovery_steps)
            )
        hints = envelope.agent_hints
        if hints is not None and hints.warnings:
            sections.append(
                "Warnings:\n" + "\n".join(f"- {item}" for item in hints.warnings)
            )
        safe_actions = (
            [item for item in hints.actions if suggested_action_is_safe(item)]
            if hints is not None
            else []
        )
        if safe_actions:
            sections.append(
                "Next actions:\n"
                + "\n".join(
                    f"- {item.to_dict()['command']}" for item in safe_actions
                )
            )
        elif hints is not None:
            templates = []
            for item in hints.actions:
                rendered = item.to_dict()
                if (
                    item.executable
                    and item.agent_allowed
                    and not item.confirmation_required
                    and not rendered["executable"]
                    and "user_agent" in rendered["placeholders"]
                ):
                    templates.append(rendered["command"])
            if templates:
                sections.append(
                    "Next action templates (fill required placeholders):\n"
                    + "\n".join(f"- {command}" for command in templates)
                )
        return "\n\n".join(section for section in sections if section)

    if envelope.status == "pending" and (command == "query" or command.startswith("job.")):
        from .rendering import render_markdown

        return render_markdown(envelope)

    if command == "query":
        from ..contracts.logview import sanitize_logview_url

        rows = data.get("rows", [])
        summary = render_key_values(
            {
                "status": envelope.status,
                "job_id": metadata.get("job_id"),
                "logview": sanitize_logview_url(metadata.get("logview"), include_access_token=True),
                "project": metadata.get("project"),
                "elapsed_ms": metadata.get("elapsed_ms"),
                "returned_rows": data.get("returned_rows"),
                "total_rows": data.get("total_rows"),
                "has_more": data.get("has_more"),
                "next_cursor": data.get("next_cursor"),
                "current_offset": metadata.get("current_offset"),
                "bytes_scanned": metadata.get("bytes_scanned"),
                "task_cost_cpu": metadata.get("task_cost_cpu"),
                "task_cost_memory": metadata.get("task_cost_memory"),
                "tables": metadata.get("tables_used", []),
            }
        )
        body = data["raw_result"] if "raw_result" in data else render_table(rows)
        return f"{summary}\n\n{body}"

    if command in {"job.wait", "job.result"} and "raw_result" in data:
        return data["raw_result"]

    if command in {"query.cost", "query.explain"}:
        return render_key_values(data)

    if command == "meta.list-tables":
        return render_table(data.get("tables", []))

    if command == "meta.list-functions":
        return render_table(data.get("functions", []))

    if command == "meta.describe-function":
        return render_key_values(data.get("function", {}))

    if command == "meta.describe":
        # Render schema/partition_columns as nested sub-tables instead of
        # JSON-stringifying them into a single cell.
        scalar_kv: dict[str, Any] = {}
        nested_sections: list[tuple[str, list[dict[str, Any]]]] = []
        nested_keys = ("columns", "schema", "partition_columns", "partitions", "sample_rows")
        for k, v in data.items():
            if v is None:
                continue
            if k in nested_keys and isinstance(v, list) and v and all(isinstance(item, dict) for item in v):
                nested_sections.append((k, v))
            else:
                scalar_kv[k] = v
        sections = [render_key_values(scalar_kv)] if scalar_kv else []
        for label, rows in nested_sections:
            sections.append(f"\n### {label}\n")
            sections.append(render_table(rows))
        return "\n".join(sections)

    if command in {"meta.search", "meta.search-columns"}:
        return render_table(data.get("matches", []))

    if command in {"knowledge.ask", "kb.ask"}:
        # The answer is prose; putting it in a table cell would wrap it into
        # unreadable widths. Only the citations tabulate.
        answer = data.get("answer") or {}
        sections = [str(answer.get("text") or "(no answer returned)")]
        citations = data.get("citations") or []
        if citations:
            sections.append(render_table(citations))
        else:
            sections.append("No documents retrieved; this is not evidence the topic is undocumented.")
        return "\n\n".join(sections)

    if command in {"knowledge.search", "kb.search"}:
        matches = [
            {
                "title": item.get("title"),
                "score": item.get("score"),
                "uri": item.get("uri"),
                # Snippets run to hundreds of characters; a table cell would
                # either truncate silently or blow the row width out.
                "snippet": _first_lines(item.get("snippet"), 2),
            }
            for item in ((data.get("search") or {}).get("matches") or [])
        ]
        return render_table(matches) if matches else "No documents retrieved; this is not evidence the topic is undocumented."

    if command == "data.sample":
        return render_table(data.get("rows", []))

    if command == "skill.list":
        return render_table(data.get("skills", []))

    return render_key_values(data if isinstance(data, dict) else {"value": data})


_RECORD_COLLECTION_KEYS: dict[str, tuple[str, str]] = {
    "agent.skill.list": ("installed", "installation"),
    "data.sample": ("rows", "value"),
    "job.list": ("jobs", "job"),
    "job.result": ("rows", "value"),
    "job.wait": ("rows", "value"),
    "meta.list-projects": ("projects", "project"),
    "meta.list-schemas": ("schemas", "schema"),
    "meta.list-tables": ("tables", "table"),
    "meta.list-functions": ("functions", "function"),
    "meta.partitions": ("partitions", "partition"),
    "meta.search": ("matches", "match"),
    "meta.search-columns": ("matches", "match"),
    "meta.semantic.list-missing": ("tables", "table"),
    "query": ("rows", "value"),
}


_RECORD_DEFAULT_COLUMNS: dict[str, list[str]] = {
    "agent.skill.list": ["platform", "install_path", "installed_version_marker"],
    "job.list": ["job_id", "status", "progress", "project", "submitted_at"],
    "meta.list-projects": ["name"],
    "meta.list-schemas": ["name"],
    "meta.list-functions": ["function_name", "project", "schema_name", "class_type", "owner"],
    "meta.list-tables": [
        "table_name",
        "schema_name",
        "qualified_name",
        "table_type",
        "description",
        "partition_columns",
    ],
    "meta.search": ["table_name", "description", "score", "matched_columns"],
    "meta.search-columns": [
        "table_name",
        "column_name",
        "column_type",
        "column_comment",
        "score",
    ],
    "meta.partitions": ["partition"],
    "meta.semantic.list-missing": [
        "table_name",
        "schema_name",
        "description",
        "column_count",
    ],
}


_CONTROL_RECORD_COLUMNS = [
    "version",
    "command",
    "status",
    "error_code",
    "error_message",
    "suggestion",
    "recoverable",
    "data",
    "metadata",
    "agent_hints",
]


def _record_collection(
    envelope: Envelope,
) -> tuple[list[dict[str, Any]], list[str]] | None:
    """Extract a command's record collection without confusing objects for rows."""
    if envelope.status != "success":
        return None
    if envelope.command in {"query", "job.wait", "job.result"}:
        if envelope.metadata.get("result_kind") == "statement" or "raw_result" in envelope.data:
            return None
    spec = _RECORD_COLLECTION_KEYS.get(envelope.command)
    if spec is None or not isinstance(envelope.data, dict):
        return None
    key, scalar_name = spec
    if key not in envelope.data:
        return None
    values = envelope.data.get(key)
    if not isinstance(values, list):
        return None

    rows: list[dict[str, Any]] = []
    for value in values:
        if isinstance(value, dict):
            rows.append(dict(value))
        else:
            rows.append({scalar_name: value})

    columns: list[str] = []
    if envelope.command in {"query", "job.wait", "job.result", "data.sample"}:
        schema = envelope.data.get("schema")
        if isinstance(schema, list):
            columns = [
                str(column["name"])
                for column in schema
                if isinstance(column, dict) and column.get("name") is not None
            ]
    if not columns:
        columns = list(_RECORD_DEFAULT_COLUMNS.get(envelope.command, []))
    return rows, columns


def _control_record(envelope: Envelope) -> dict[str, Any]:
    payload = envelope.to_dict()
    error = payload.get("error") or {}
    return {
        "version": payload.get("version"),
        "command": payload.get("command"),
        "status": payload.get("status"),
        "error_code": error.get("code"),
        "error_message": error.get("message"),
        "suggestion": error.get("suggestion"),
        "recoverable": error.get("recoverable"),
        "data": payload.get("data"),
        "metadata": payload.get("metadata"),
        "agent_hints": payload.get("agent_hints"),
    }


def _emit_record_format(envelope: Envelope, output_format: str, stdout: TextIO) -> None:
    """Emit row records or one self-contained control/error record."""
    collection = _record_collection(envelope)
    if collection is None:
        if output_format == "ndjson":
            emit_ndjson([envelope.to_dict()], stdout)
        else:
            _emit_csv([_control_record(envelope)], stdout, columns=_CONTROL_RECORD_COLUMNS)
        return
    rows, columns = collection
    if output_format == "ndjson":
        emit_ndjson(rows, stdout)
    else:
        _emit_csv(rows, stdout, columns=columns)


def _csv_cell(value: Any) -> Any:
    if isinstance(value, (dict, list, tuple)):
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    return value


def _emit_csv(
    rows: list[dict[str, Any]],
    stdout: TextIO,
    *,
    columns: list[str] | None = None,
) -> None:
    resolved_columns = list(columns or [])
    for row in rows:
        for column in row:
            if column not in resolved_columns:
                resolved_columns.append(column)
    if not resolved_columns:
        stdout.write("\n")
        return
    writer = csv.writer(stdout, lineterminator="\n")
    writer.writerow(resolved_columns)
    for row in rows:
        writer.writerow([_csv_cell(row.get(column, "")) for column in resolved_columns])


def _publish_result_output(
    envelope: Envelope,
    output_path: Path,
    output_format: str,
    *,
    overwrite: bool,
    max_rows: int,
    operation: str,
) -> bool:
    """Publish only completed result data and preserve resumability otherwise."""
    original_status = envelope.status
    envelope.metadata.update(
        {
            "output_path": str(output_path),
            "output_format": output_format,
            "output_overwrite": overwrite,
            "output_written": False,
            "output_deferred": original_status == "pending",
        }
    )

    if original_status == "pending":
        envelope.metadata["remote_submission_succeeded"] = True
        _attach_deferred_output_action(
            envelope,
            output_path=output_path,
            output_format=output_format,
            overwrite=overwrite,
            max_rows=max_rows,
        )
        return False
    if original_status != "success":
        return False

    # Set this before serialization so a JSON result file describes its own
    # successful publication. The flag is reverted if atomic publication fails.
    envelope.metadata["output_written"] = True
    try:
        _write_output_file(
            envelope,
            str(output_path),
            output_format,
            overwrite=overwrite,
        )
    except OSError as exc:
        envelope.status = "failure"
        envelope.metadata.update(
            {
                "output_written": False,
                "remote_execution_status": original_status,
                "remote_execution_succeeded": True,
                "remote_submission_succeeded": True,
            }
        )
        envelope.error = ErrorPayload(
            code="OUTPUT_WRITE_FAILED",
            message=(
                f"The {operation} returned `{original_status}`, but the local "
                f"output file `{output_path}` could not be published: {exc}"
            ),
            suggestion=(
                "Do not rerun or resubmit the SQL solely for this file error. The remote "
                "result remains authoritative; fetch that same job result to "
                "another path or deliberately use --overwrite."
            ),
            recoverable=True,
        )
        envelope.agent_hints = envelope.agent_hints or AgentHints()
        envelope.agent_hints.warnings.append(
            "Remote execution already succeeded; resubmitting the SQL may duplicate work."
        )
        return True
    return False


def _attach_deferred_output_action(
    envelope: Envelope,
    *,
    output_path: Path,
    output_format: str,
    overwrite: bool,
    max_rows: int,
) -> None:
    """Carry explicit output intent into the exact resumable job-result action."""
    data = envelope.data if isinstance(envelope.data, dict) else {}
    metadata = envelope.metadata if isinstance(envelope.metadata, dict) else {}
    job_id = data.get("job_id") or metadata.get("job_id")
    envelope.agent_hints = envelope.agent_hints or AgentHints()
    envelope.agent_hints.warnings.append(
        "The job is still pending; no result file was created. Fetch the same "
        "job when it completes instead of resubmitting the SQL."
    )
    if not isinstance(job_id, str) or not job_id.strip():
        return
    resume_metadata = {
        "job_id": job_id,
        "project": metadata.get("project"),
        "output_path": str(output_path),
        "output_format": output_format,
        "output_overwrite": overwrite,
    }
    resume_action = action(
        "job.result",
        data={"job_id": job_id, "max_rows": max_rows},
        metadata=resume_metadata,
        effect="local_write",
    )
    envelope.agent_hints.actions = [
        resume_action,
        *(
            candidate
            for candidate in envelope.agent_hints.actions
            if candidate.id != "job.result"
        ),
    ]


def _prepare_output_path(raw_path: str, *, overwrite: bool) -> Path:
    """Validate local publication before a query can cause remote effects."""
    path = Path(os.path.abspath(Path(raw_path).expanduser()))
    if path.is_dir():
        raise ValidationError(
            f"`--output` must name a file, but `{path}` is a directory."
        )
    if os.path.lexists(path) and not overwrite:
        raise ValidationError(
            f"Output file `{path}` already exists.",
            suggestion="Choose another path or add --overwrite deliberately.",
        )
    try:
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=path.parent,
            prefix=f".{path.name}.preflight.",
            suffix=".tmp",
        ):
            pass
    except OSError as exc:
        raise ValidationError(
            f"Output directory `{path.parent}` is not writable: {exc}",
            suggestion="Choose a writable --output path before running the query.",
        ) from exc
    return path


def _write_output_file(
    envelope: Envelope,
    raw_path: str,
    output_format: str,
    *,
    overwrite: bool = False,
) -> Path:
    path = Path(os.path.abspath(Path(raw_path).expanduser()))
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    temporary_path: Path | None = None
    try:
        with NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            newline="",
            dir=path.parent,
            prefix=f".{path.name}.",
            suffix=".tmp",
            delete=False,
        ) as handle:
            temporary_path = Path(handle.name)
            if output_format in {"csv", "ndjson"}:
                _emit_record_format(envelope, output_format, handle)
            elif output_format == "table":
                handle.write(_render_human(envelope) + "\n")
            else:
                emit_json(envelope.to_dict(), handle)
            handle.flush()
            os.fsync(handle.fileno())
        if overwrite:
            os.replace(temporary_path, path)
            temporary_path = None
        else:
            _publish_new_output(temporary_path, path)
    finally:
        if temporary_path is not None:
            try:
                temporary_path.unlink()
            except FileNotFoundError:
                pass
    return path


_RECORD_FORMAT_COMMANDS = frozenset(_RECORD_COLLECTION_KEYS)


def _validate_output_request(args: argparse.Namespace, command_name: str) -> None:
    """Reject output combinations that cannot produce the requested shape.

    This runs before constructing the application/backend so a presentation
    error cannot occur after a mutating command has already executed.
    """
    if _is_job_diagnosis_stream(args):
        if args.format not in {None, "json", "ndjson"}:
            raise _OutputFormatError(
                "`job diagnose --stream` emits JSONL.",
                suggestion="Use --stream by itself or with --format ndjson.",
            )
        return
    if (
        command_name in {"query", "job.result"}
        and getattr(args, "output_format", None)
        and not getattr(args, "output", None)
    ):
        raise _OutputFormatError(
            "`--output-format` requires --output <path>.",
            suggestion="Add --output <path>, or remove --output-format.",
        )

    record_format = _requested_record_format(args)
    if record_format is None:
        return
    if command_name not in _RECORD_FORMAT_COMMANDS:
        current_command = getattr(args, "public_command", None) or command_name
        supported = ", ".join(sorted(public_name(name) for name in _RECORD_FORMAT_COMMANDS))
        raise _OutputFormatError(
            f"`--format {record_format}` requires a record-producing command; "
            f"`{current_command}` returns a structured object instead. "
            f"Supported commands: {supported}.",
            suggestion="Use --format json for structured non-record results.",
        )
    if command_name == "query" and _requested_query_mode(args) in {"cost", "explain", "validate"}:
        raise _OutputFormatError(
            "Query analysis commands return structured objects and cannot use "
            f"`--format {record_format}`.",
            suggestion="Use --format json or --format table for query analysis.",
        )
    if command_name == "query" and getattr(args, "dry_run", False):
        raise _OutputFormatError(
            f"`query --dry-run` returns an analysis object, not records, and cannot use "
            f"`--format {record_format}`.",
            suggestion="Use --format json or --format table for dry-run output.",
        )
    if (
        command_name == "job.wait"
        and getattr(args, "stream", False)
        and record_format != "ndjson"
    ):
        raise _OutputFormatError(
            "`job wait --stream` emits NDJSON and cannot use --format csv.",
            suggestion="Remove --format csv, or use --format ndjson.",
        )
