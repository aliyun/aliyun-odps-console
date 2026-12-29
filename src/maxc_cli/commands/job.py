"""Job command registration and handlers."""

from __future__ import annotations

import argparse
import hashlib
import os
import shlex
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import TYPE_CHECKING, Any, TextIO

from ..commands.query import _query_output_format, scoped_sql
from ..commands.registry import _add_required_subparsers, _make_parser, positive_int
from ..commands.resource import _add_metadata_batch_args, _add_ops_command, _structured_request
from ..contracts.mcp_inputs import JOB, SNAPSHOT
from ..contracts.values import now_utc_iso
from ..exceptions import ErrorPayload, ValidationError
from ..models import AgentHints, Envelope, action
from ..presentation.rendering import emit_ndjson
from ..presentation.results import (
    _emit_envelope,
    _prepare_output_path,
    _publish_result_output,
    _set_envelope_exit_code,
)
from ..runtime.invocation import current_cli_entry_point
from ..sql.input import read_sql_input
from ..state.files import publish_new_output as _publish_new_output
from . import mcp_inputs
from .registry import _command_name

if TYPE_CHECKING:
    from ..app import MaxCApp


from .contracts import CommandContract, _manifest_condition, _manifest_effect


def _diagnosis_effects():
    return [
        _manifest_effect("remote", "read", "maxcompute_job", when={"all": [
            _manifest_condition("stream", equals=False),
            _manifest_condition("stdin", equals=False),
            _manifest_condition("file", present=False),
            _manifest_condition("diagnosis_id", present=False),
            _manifest_condition("native_rules", equals=False),
            _manifest_condition("question", present=False),
        ]}),
        _manifest_effect("remote", "create", "topconsole_sql_diagnosis_task",
                         when={"any": [_manifest_condition("native_rules", equals=True),
                                       {"runtime": "structured_native_rules_request_without_receipt"}]},
                         confirmation="--allow-write for the exact job"),
        _manifest_effect("remote", "read", "topconsole_sql_diagnosis_task",
                         when={"any": [_manifest_condition("diagnosis_id", present=True),
                                       {"runtime": "structured_native_rules_request"}]}),
        _manifest_effect("remote", "authenticate", "catalog_mcp_access_token",
                         when={"runtime": "gateway_diagnosis"}),
        _manifest_effect("remote", "create", "gateway_job_diagnosis_run",
                         when={"runtime": "gateway_diagnosis"},
                         confirmation="--allow-write for the exact job"),
        _manifest_effect("remote", "consume_credits", "maxagent",
                         when={"runtime": "gateway_diagnosis"},
                         note="Gateway model analysis may consume MaxAgent Credits."),
    ]


DIAGNOSIS_CONTRACT = CommandContract(
    effects=_diagnosis_effects,
    write_opt_in=lambda args: args.stream or args.stdin or args.file is not None or args.native_rules or args.question is not None,
)


RULES_CONTRACT = CommandContract(
    effects=lambda: [
        _manifest_effect("remote", "trigger", "topconsole_sql_diagnosis_task",
                         when=_manifest_condition("start", equals=True),
                         note="Starts a rule check for one existing SQL instance. Does not submit SQL."),
        _manifest_effect("remote", "read", "topconsole_sql_diagnosis_task"),
    ],
    write_opt_in=False,
)


class _JobListLimit(argparse.Action):
    """Distinguish an explicit --limit 20 from the default on a file request."""

    def __call__(self, parser, namespace, values, option_string=None):
        namespace.limit_supplied = True
        setattr(namespace, self.dest, values)


def register(subparsers, schemas=None):
    job_parser = _make_parser(subparsers, "job", "job", help="Manage async jobs")
    job_subparsers = _add_required_subparsers(job_parser, dest="job_command")

    job_submit = _make_parser(
        job_subparsers,
        "submit",
        "job.submit",
        help="Submit a MaxCompute SQL statement as an async job",
    )
    job_submit.add_argument("sql_parts", nargs="*", help="MaxCompute SQL statement")
    job_submit.add_argument("--file", help="Read SQL from file")
    job_submit.add_argument("--stdin", action="store_true", help="Read SQL from stdin")
    job_submit.add_argument("--project", help="Target MaxCompute project")
    job_submit.add_argument("--schema", help="Exact default schema for this SQL statement")
    job_submit.add_argument("--json", action="store_true", help="Output as JSON envelope")
    job_submit.add_argument("--max-rows", type=positive_int, default=100, help="Maximum rows to return (default: 100)")
    job_submit.add_argument("--cost-check", type=float, help="Submit a SQLCost task first and abort above this threshold (CU)")
    job_submit.add_argument("--idempotency-key", help="Deduplication key for retries")
    job_submit.add_argument("--dry-run", action="store_true", help="Submit a SQLCost task without running the query")
    job_submit.add_argument("--mcqa", action="store_true", default=None, help="Submit the job via MCQA v1")
    job_submit.add_argument("--maxqa", action="store_true", default=False, help="Submit the job via MCQA v2")
    job_submit.add_argument("--no-mcqa", action="store_true", default=False, help="Disable MCQA for this submission")
    job_submit.add_argument("--mcqa-version", choices=["v1", "v2"], help="MCQA version to use")
    job_submit.add_argument("--quota", help="MCQA v2 quota name")
    # Compatibility-only: resumable job submission never performs fallback.
    # Keep the old flags parseable so existing automation gets a typed runtime
    # error for the positive form and a strict no-op for the negative form.
    job_submit.add_argument(
        "--mcqa-fallback",
        dest="mcqa_fallback",
        action="store_true",
        default=None,
        help=argparse.SUPPRESS,
    )
    job_submit.add_argument(
        "--no-mcqa-fallback",
        dest="mcqa_fallback",
        action="store_false",
        help=argparse.SUPPRESS,
    )
    job_submit.add_argument(
        "--force",
        action="store_true",
        default=False,
        help="Allow the entire explicitly authorized SQL input, including every statement in a script",
    )
    job_submit.set_defaults(handler=_handle_job_submit, mcqa_fallback=None)

    job_status = _make_parser(job_subparsers, "status", "job.status", help="Show job status")
    job_status.add_argument("job_id", help="Job ID returned by submit")
    job_status.add_argument("--project", help="Project that owns the job (uses stored submission context when omitted)")
    job_status.add_argument("--json", action="store_true", help="Output as JSON envelope")
    job_status.set_defaults(handler=_handle_job_status)

    job_wait = _make_parser(job_subparsers, "wait", "job.wait", help="Wait for a job to finish")
    job_wait.add_argument("job_id", help="Job ID returned by submit")
    job_wait.add_argument("--project", help="Project that owns the job (uses stored submission context when omitted)")
    job_wait.add_argument("--json", action="store_true", help="Output as JSON envelope")
    job_wait.add_argument("--stream", action="store_true", help="Emit buffered lifecycle events as NDJSON after the wait completes")
    job_wait.add_argument("--timeout", type=positive_int, default=None, help="Timeout in seconds (default: 300)")
    job_wait.set_defaults(handler=_handle_job_wait)

    rules = _make_parser(job_subparsers, "rules", "job.rules", help="Run or resume native SQL job rules")
    rules.add_argument("job_id", help="Original SQL instance ID")
    rules.add_argument("--project", required=True, help="Project that owns this instance")
    request = rules.add_mutually_exclusive_group(required=True)
    request.add_argument("--start", action="store_true", help="Start a rule check for this existing SQL instance")
    request.add_argument("--diagnosis-id", help="Read only the original task with this diagnosisId")
    rules.add_argument("--json", action="store_true", help="Output as JSON envelope")
    rules.epilog = (
        "Examples\n  maxc job rules job_id --project my_proj --start --json\n"
        "  maxc job rules job_id --project my_proj --diagnosis-id diagnosis_id --json\n"
        "A pending response includes the ID to resume. This command does not run the SQL again."
    )
    rules.set_defaults(handler=_handle_job_rules, maxc_contract=RULES_CONTRACT)

    job_diagnose = _make_parser(job_subparsers, "diagnose", "job.diagnose", help="Diagnose job status and failure reasons")
    _add_metadata_batch_args(job_diagnose)
    mcp_inputs.register(job_diagnose, JOB, (schemas or SNAPSHOT)[JOB])
    job_diagnose.add_argument("--diagnosis-id", help="Read back an existing native diagnosis by its returned diagnosisId")
    job_diagnose.add_argument("--json", action="store_true", help="Output as JSON envelope")
    job_diagnose.add_argument(
        "--stream",
        action="store_true",
        help="Emit live JSONL events. Requires --allow-write. The default Gateway may consume MaxAgent Credits",
    )
    job_diagnose.epilog = (
        "Examples\n  maxc job diagnose job_id --project my_proj\n"
        "  maxc job diagnose job_id --project my_proj --native-rules --allow-write\n"
        "  maxc job diagnose job_id --project my_proj --diagnosis-id diagnosis_id\n"
        "  maxc job diagnose job_id --project my_proj --question 'Why was this slow?' --allow-write\n"
        "The first form reads job state. Use the returned diagnosisId to resume without starting another task.\n"
        "Use --stream with a job ID for live MCP Gateway diagnosis. It may consume MaxAgent Credits.\n"
        "File input replaces the job, project and diagnosis options and requires --allow-write."
    )
    job_diagnose.set_defaults(handler=_handle_job_diagnose, maxc_contract=DIAGNOSIS_CONTRACT)

    for name, description in (
        ("task-detail", "Read raw task detail v2, including operator metrics"),
        ("task-summary", "Read the service task summary"),
        ("workers", "List task workers and their log IDs"),
        ("worker-log", "Read one worker log with a bounded requested size"),
    ):
        inspection = _make_parser(job_subparsers, name, f"job.{name}", help=description)
        inspection.add_argument("job_id", help="Job or instance ID")
        inspection.add_argument("--project", help="Project owning the job (uses stored context when omitted)")
        inspection.add_argument("--json", action="store_true", help="Output as JSON envelope")
        if name == "worker-log":
            inspection.add_argument("log_id", nargs="?", help="Worker log_id from job worker list. Omit with --first-worker --summary")
            inspection.add_argument("--log-type", choices=("stdout", "stderr", "waterfall_summary", "jstack", "pstack", "hs_err_log", "coreinfo"), default="stdout",
                                    help="Worker log type to retrieve (default: stdout)")
            inspection.add_argument("--size", type=positive_int, default=1048576, help="Requested log size in bytes (default: 1048576; must be positive)")
            inspection.add_argument("--summary", action="store_true", help="Report bounded response bytes and source request ID without log content")
            inspection.add_argument("--first-worker", action="store_true", help="With --summary, use the first Worker with a log_id on this instance")
            inspection.add_argument("--task-name", help="Task name for --first-worker; omit for a single-task instance")
        else:
            inspection.add_argument("--task-name", help="Task name; omit only for a single-task instance")
        inspection.set_defaults(handler=_handle_job_inspect, inspection_section=name)

    logview_save = _make_parser(job_subparsers, "logview-save", "job.logview-save",
                                help="Save one instance's offline LogView or selected source attachment")
    logview_save.add_argument("instance", help="Original instance ID")
    logview_save.add_argument("--project", required=True, help="Project that owns the instance")
    logview_save.add_argument("--kind", choices=("source-xml", "source-entity", "result", "worker-details"),
                              help="Select raw source XML, source entity JSON, exportable result JSON or Worker detail JSON")
    logview_save.add_argument("--output", required=True, help="New attachment file")
    logview_save.add_argument("--json", action="store_true", help="Output a JSON receipt")
    logview_save.set_defaults(handler=_handle_job_logview_save)

    job_result = _make_parser(job_subparsers, "result", "job.result", help="Fetch job results")
    job_result.add_argument("job_id", help="Job ID returned by submit")
    job_result.add_argument("--project", help="Project that owns the job (uses stored submission context when omitted)")
    job_result.add_argument("--json", action="store_true", help="Output as JSON envelope")
    job_result.add_argument("--max-rows", type=positive_int, default=100, dest="max_rows", help="Maximum rows to return (default: 100)")
    job_result.add_argument("--cursor", default=None, help="Pagination cursor from previous response")
    job_result.add_argument("--output", help="Write a successful result page to file")
    job_result.add_argument(
        "--output-format",
        choices=["table", "json", "csv", "ndjson"],
        help="Output file format",
    )
    job_result.add_argument(
        "--overwrite",
        action="store_true",
        help="Replace an existing --output file (default: fail before fetching the result)",
    )
    job_result.set_defaults(handler=_handle_job_result)

    job_cancel = _make_parser(job_subparsers, "cancel", "job.cancel", help="Cancel a job")
    job_cancel.add_argument("job_id", help="Job ID returned by submit")
    job_cancel.add_argument("--project", help="Project that owns the job (uses stored submission context when omitted)")
    job_cancel.add_argument("--json", action="store_true", help="Output as JSON envelope")
    job_cancel.set_defaults(handler=_handle_job_cancel)

    job_list = _make_parser(job_subparsers, "list", "job.list", help="List jobs")
    job_list.add_argument("--project", help="Target MaxCompute project")
    job_list.add_argument("--json", action="store_true", help="Output as JSON envelope")
    job_list.add_argument("--limit", type=positive_int, default=20, action=_JobListLimit, help="Maximum number of jobs to return (default: 20)")
    _add_metadata_batch_args(job_list, example={
        "project": "my_proj", "window": {"start": "2026-01-01T00:00:00+08:00", "end": "2026-01-02T00:00:00+08:00"},
        "page": {"limit": 5},
    })
    job_list.add_argument("--start", help="Start of the job window (RFC 3339; project lists use the ODPS front end)")
    job_list.add_argument("--end", help="Exclusive end of the job window (RFC 3339)")
    job_list.add_argument("--quota", help="List jobs by exact compute Quota nickname using the observation index")
    job_list.add_argument("--parent", help="Verify the parent of the child specified by --quota")
    job_list.add_argument("--anchor-instance", help="Read same-signature jobs for this exact instance using the observation index")
    job_list.add_argument("--instance-id", action="append", help="Filter by an exact instance ID. Repeat to select more than one")
    job_list.add_argument("--status", choices=("running", "terminated", "failed", "cancelled", "submitted", "suspended"),
                          help="submitted requires --quota, suspended is project-only")
    job_list.add_argument("--job-type", help="Filter by exact native task type or observation-index job type, for example SQL")
    job_list.add_argument("--cursor", help="Continuation from the same source window")
    batch_example = job_list.epilog
    job_list.epilog = (
        "Examples\n  maxc job list --limit 20\n  maxc job list --project my_proj --status running\n"
        "  maxc job list --quota analytics --start 2026-01-01T00:00:00Z --end 2026-01-02T00:00:00Z\n"
        "With filters, the default window is the last 24 hours. To page, repeat the returned window, "
        "filters and limit with --cursor. Specify both --start and --end or neither. Windowed limit is 1–100.\n"
        "Quota or anchor history uses the observation index (up to seven days). Use --anchor-instance "
        "without --quota, --status, --job-type or --instance-id. File input replaces all scope and paging flags."
    )
    job_list.epilog += "\n\n" + batch_example
    job_list.set_defaults(handler=_handle_job_list, limit_supplied=False)
    for name, operation, summary in (
        ("count", "job_count", "Count visible FE job outcomes in one project or the current region"),
        ("top", "job_top_list", "Read a source-ranked page of jobs by a resource metric"),
        ("snapshot", "job_snapshot_list", "Read timestamped job resource requests and usage for a project or quota"),
    ):
        _add_ops_command(job_subparsers, name, "job." + name, operation, summary)
    evidence = _add_ops_command(job_subparsers, "evidence", "job.evidence", "job_execution_evidence_get",
                                "Read source evidence for the exact job")
    evidence.add_argument("--project", help="Project that owns the instance (default: current project)")
    evidence.add_argument("--instance", help="Exact instance ID for the evidence target")
    evidence.add_argument(
        "--sections", action="append",
        help="Select up to nine distinct sections, separated by commas or repeated flags: context, instance, "
        "timeline, source-entity, rules, execution-history, substatus-history, operation-history, job-graph. "
        "For multiple sections check sections and sectionStatus in data or error.context. "
        "Request mv-refresh alone with --view-schema and --view-name. Rules report stored results only, "
        "without certifying exhaustive evaluation.",
    )

    _add_ops_command(job_subparsers, "tuning", "job.tuning", "sql_ai_tuning_read",
                     "Read SQL AI Tuning statistics, credits or CU savings within the authenticated account")

    anomaly = _make_parser(job_subparsers, "anomaly", "job.anomaly", help="Inspect detected job anomalies")
    _add_ops_command(_add_required_subparsers(anomaly, dest="anomaly_command"), "list",
                     "job.anomaly.list", "job_anomaly_list", "List detected job anomalies by job end time")

    periodic_tasks = _make_parser(
        job_subparsers, "periodic-task", "job.periodic-task", help="Read periodic tasks and their runs",
    )
    periodic_task_commands = _add_required_subparsers(periodic_tasks, dest="periodic_task_command")
    for name, operation, summary in (
        ("list", "periodic_tasks_list", "List periodic tasks"),
        ("get", "periodic_task_get", "Read the configuration of an exact periodic task"),
        ("runs", "periodic_task_job_list", "List executions of an exact periodic task"),
    ):
        _add_ops_command(periodic_task_commands, name, f"job.periodic-task.{name}", operation, summary)

    _add_ops_command(job_subparsers, "quota-usage", "job.quota-usage", "job_quota_usage",
                     "Read aligned job and Quota resource samples for an instance")
    _add_ops_command(job_subparsers, "compare", "job.compare", "job_compare",
                     "Compare two exact job instances in one project")
    _add_ops_command(job_subparsers, "metrics", "job.metrics", "job_metrics_query",
                     "Read job metrics for a project, Quota, or the authenticated account")


def _handle_job_submit(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    from ..runtime.managed_shell import require_native_sql

    if not args.dry_run:
        require_native_sql()
    sql = read_sql_input(
        args.sql_parts,
        file_path=args.file,
        use_stdin=args.stdin,
        stdin_text=sys.stdin.read() if args.stdin else None,
    )
    envelope = app.submit_job(
        sql=scoped_sql(sql, args.schema),
        project=args.project,
        max_rows=args.max_rows,
        cost_check=args.cost_check,
        idempotency_key=args.idempotency_key,
        force=args.force,
        dry_run=args.dry_run,
        mcqa=args.mcqa,
        maxqa=args.maxqa,
        no_mcqa=args.no_mcqa,
        mcqa_version=args.mcqa_version,
        quota=args.quota,
        mcqa_fallback=args.mcqa_fallback,
    )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_job_status(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    envelope = app.job_status(args.job_id, project=args.project)
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_job_wait(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    envelope, events = app.job_wait(args.job_id, timeout=args.timeout, project=args.project)
    if args.stream:
        _set_envelope_exit_code(envelope, args)
        # Backend lifecycle events are advisory. Always end the stream with a
        # self-contained terminal record derived from the authoritative
        # Envelope, replacing any abbreviated terminal event returned by a
        # backend adapter.
        if events and events[-1].get("type") in {
            "completed",
            "failed",
            "cancelled",
            "pending",
            "unknown",
        }:
            events = events[:-1]
        events.append(_job_wait_terminal_event(envelope))
        emit_ndjson(events, stdout)
        return
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_job_inspect(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    envelope = app.job_inspect(
        args.job_id, section=args.inspection_section, project=args.project,
        task_name=getattr(args, "task_name", None), log_id=getattr(args, "log_id", None),
        log_type=getattr(args, "log_type", "stdout"), size=getattr(args, "size", 1048576),
        summary=getattr(args, "summary", False),
        first_worker=getattr(args, "first_worker", False),
    )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_job_logview_save(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    output = _prepare_output_path(args.output, overwrite=False)
    queueing = None
    if args.kind:
        if output.suffix != (".xml" if args.kind == "source-xml" else ".json"):
            raise ValidationError("Use .xml for source XML and .json for the other LogView attachments.")
        attachment, source = app.job_logview_detail_attachment(args.project, args.instance, args.kind)
    else:
        attachment, source, queueing = app.job_logview_attachment(args.project, args.instance)
    staged = None
    try:
        with NamedTemporaryFile(mode="wb", dir=output.parent, prefix=f".{output.name}.", delete=False) as handle:
            staged = Path(handle.name)
            handle.write(attachment)
            handle.flush()
            os.fsync(handle.fileno())
        _publish_new_output(staged, output)
    except OSError as exc:
        raise ValidationError("Cannot publish the LogView attachment to a new output file.", context=source) from exc
    finally:
        if staged is not None:
            staged.unlink(missing_ok=True)
    envelope = Envelope(
        command="job.logview-save", status="success",
        data={"project": args.project, "instance": args.instance, "output": args.output,
              "bytes": len(attachment), "sha256": hashlib.sha256(attachment).hexdigest(), "source": source,
              **({"kind": args.kind} if args.kind else {}), **({"queueing": queueing} if queueing else {})},
    )
    app.log(envelope.command, envelope.status, envelope.metadata)
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _add_rule_continuation(envelope: Envelope, args: argparse.Namespace) -> None:
    if (envelope.metadata.get("backend") == "topconsole" and envelope.data.get("diagnosisId")
            and (envelope.status == "pending" or (envelope.error and envelope.error.recoverable))):
        hints = envelope.agent_hints or AgentHints()
        config_path = getattr(args, "requested_config_path", None)
        hints.actions.insert(0, action(
            envelope.command,
            title="Continue the existing native diagnosis",
            data={"diagnosis_id": envelope.data["diagnosisId"]},
            metadata={**envelope.metadata, "config_path": str(config_path) if config_path else None},
        ))
        envelope.agent_hints = hints


def _handle_job_rules(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    request = {"project": args.project, "instance_id": args.job_id}
    envelope = app.job_rules(request, diagnosis_id=args.diagnosis_id)
    _add_rule_continuation(envelope, args)
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_job_diagnose(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    gateway = mcp_inputs.values(args)
    gateway.pop("project", None)
    gateway.pop("question", None)
    if gateway and (args.native_rules or args.diagnosis_id or args.stdin or args.file):
        raise ValidationError("Do not mix Gateway parameters with a native or structured request.")
    if gateway and args.question is None and not args.stream:
        raise ValidationError("Supply --question or --stream when specifying Gateway diagnosis options.")
    if args.native_rules or args.question is not None:
        if (not args.project and not args.logview_url) or args.diagnosis_id is not None or args.stdin or args.file:
            raise ValidationError("Supply --project without --diagnosis-id, --stdin or --file.")
        if bool(args.job_id) == bool(args.logview_url):
            raise ValidationError("Supply a job ID, or use --logview-url instead with --question.")
        request = {"project": args.project} if args.project else {}
        if args.job_id:
            request["instance_id"] = args.job_id
        if args.native_rules:
            request["source"] = "native_rules"
        else:
            request.update(gateway, question=args.question)
    elif args.diagnosis_id is not None:
        if args.stream or args.stdin or args.file is not None or not args.job_id or not args.project:
            raise ValidationError("--diagnosis-id requires the original job ID and --project, without --stream, --stdin or --file.")
        request = {"source": "native_rules", "project": args.project, "instance_id": args.job_id}
    else:
        request = _structured_request(args)
        if request is not None and (args.job_id or args.project):
            raise ValidationError("Use either a structured diagnosis request or job scope flags.")
        if isinstance(request, dict) and request.get("source") != "native_rules":
            from ..state.mcp_inputs import structured_schema
            args.mcp_input_schema = structured_schema(app, request, args.mcp_input_schema)
    if request is None and args.stream and args.logview_url:
        if args.job_id:
            raise ValidationError("Use either a Logview URL or job ID.")
        request = dict(gateway)
        if args.project:
            request["project"] = args.project
    if request is None and not args.job_id:
        raise ValidationError("Supply a job ID, or use --logview-url with --project and --question.")
    if not args.stream and request is None:
        envelope = app.job_diagnose(args.job_id, project=args.project)
        _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")
        return

    def emit_progress(progress: dict[str, Any]) -> None:
        event: dict[str, Any] = {"type": "progress"}
        event.update({key: progress[key] for key in ("message", "progress", "total") if key in progress})
        meta = progress.get("_meta")
        if isinstance(meta, dict):
            event.update({key: meta[key] for key in ("phase", "run_id") if isinstance(meta.get(key), str)})
        emit_ndjson([event], stdout)
        stdout.flush()

    try:
        if args.diagnosis_id is not None:
            envelope = app.job_diagnose_request(request, diagnosis_id=args.diagnosis_id)
        elif request is not None:
            envelope = app.job_diagnose_request(request, on_progress=emit_progress if args.stream else None,
                                                input_schema=args.mcp_input_schema)
        else:
            envelope = app.job_diagnose_stream(args.job_id, project=args.project, on_progress=emit_progress,
                                               options=gateway, input_schema=args.mcp_input_schema)
    except KeyboardInterrupt:
        envelope = Envelope(
            command="job.diagnose",
            status="failure",
            error=ErrorPayload(
                code="DIAGNOSIS_INTERRUPTED",
                message="The live diagnosis was interrupted.",
                suggestion=None,
                recoverable=False,
                exit_code=130,
            ),
        )
        _prepare_job_failure_envelope(envelope, args)
        app.log(envelope.command, envelope.status, envelope.metadata, error={"code": envelope.error.code})

    _add_rule_continuation(envelope, args)
    if args.stream:
        _set_envelope_exit_code(envelope, args)
        _emit_job_stream_terminal(envelope, args, stdout)
    else:
        _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_job_result(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    output_path = (
        _prepare_output_path(args.output, overwrite=args.overwrite)
        if args.output
        else None
    )
    envelope = app.job_result(
        args.job_id,
        max_rows=args.max_rows,
        cursor=args.cursor,
        project=args.project,
    )
    if output_path is not None:
        publication_failed = _publish_result_output(
            envelope,
            output_path,
            _query_output_format(args),
            overwrite=args.overwrite,
            max_rows=args.max_rows,
            operation="job result",
        )
        if publication_failed:
            app.log(
                envelope.command,
                envelope.status,
                envelope.metadata,
                error=envelope.error.to_dict() if envelope.error else None,
            )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_job_cancel(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    envelope = app.cancel_job(args.job_id, project=args.project)
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_job_list(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    request = _structured_request(args)
    if args.parent is not None and (not args.parent.strip() or not args.quota):
        raise ValidationError("Supply --parent with a child --quota.")
    flags = _job_list_source_flags(args)
    implicit_window = False
    if request is not None:
        if args.project or flags or args.limit_supplied:
            raise ValidationError("Use either the source job request or command-line scope flags.")
    elif flags:
        if (args.start is None) != (args.end is None) or (args.cursor and args.start is None):
            raise ValidationError("Supply --start and --end together. With --cursor repeat the original window.")
        implicit_window = args.start is None
        if implicit_window:
            end = datetime.now(timezone.utc).replace(microsecond=0)
            window = {"start": (end - timedelta(days=1)).isoformat(), "end": end.isoformat()}
        else:
            window = {"start": args.start, "end": args.end}
        request = {"window": window, "page": {"limit": args.limit}}
        if args.cursor:
            request["page"]["cursor"] = args.cursor
        project = args.project or app.config.default_project
        if args.anchor_instance:
            if args.quota or args.instance_id or args.status or args.job_type:
                raise ValidationError("Anchor history uses the original project and source signature.")
            request["anchor"] = {"project": project, "instanceId": args.anchor_instance}
        else:
            if args.project or not args.quota:
                request["project"] = project
            if args.quota:
                request["quota"] = {"name": args.quota}
                if args.parent:
                    request["quota"]["parent"] = {"name": args.parent}
            filters = {key: value for key, value in (("instanceIds", args.instance_id),
                       ("status", args.status), ("jobType", args.job_type)) if value}
            if filters:
                request["filters"] = filters
    if request is None:
        envelope = app.list_jobs(limit=args.limit, project=args.project)
    else:
        operation = "job_history_list" if "anchor" in request else "job_runs_list"
        envelope = app.ops_read("job.list", operation, request)
        if implicit_window:
            envelope.metadata["window"] = window
        if "quota" in request or "anchor" in request:
            envelope.agent_hints = envelope.agent_hints or AgentHints()
            envelope.agent_hints.warnings.append(
                "This query uses the MaxCompute observation index (ListJobInfos) for Quota or "
                "same-signature history. Its totals and empty pages describe the index's coverage only.",
            )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _job_wait_terminal_event(envelope: Envelope) -> dict[str, Any]:
    """Build a self-contained terminal NDJSON event for silent wait outcomes.

    Remote timeout and connection-error paths return no progress events. A
    stream consumer must still receive an unambiguous final record instead of
    interpreting empty stdout as success.
    """
    payload = envelope.to_dict()
    event_type = {
        "failure": "failed",
        "pending": "pending",
        "success": "completed",
    }.get(envelope.status, envelope.status)
    data = payload.get("data") or {}
    nested_job = data.get("job") if isinstance(data, dict) else None
    job_status = None
    if isinstance(nested_job, dict):
        job_status = str(nested_job.get("status") or "").lower()
    if job_status == "cancelled":
        event_type = "cancelled"
    elif job_status in {"failure", "failed"}:
        event_type = "failed"
    elif job_status and job_status not in {
        "pending",
        "queued",
        "running",
        "suspended",
        "cancel_requested",
        "success",
        "completed",
    }:
        event_type = "unknown"
    job_id = envelope.metadata.get("job_id")
    if job_id is None and isinstance(nested_job, dict):
        job_id = nested_job.get("job_id")
    if job_id is None and isinstance(envelope.data, dict):
        job_id = envelope.data.get("job_id")
    event: dict[str, Any] = {
        "type": event_type,
        "ts": now_utc_iso(),
        "status": envelope.status,
        "job_id": job_id,
        "data": data,
        "metadata": payload.get("metadata") or {},
        "error": payload.get("error"),
        "agent_hints": payload.get("agent_hints"),
    }
    return event




def _emit_job_stream_terminal(envelope: Envelope, args: argparse.Namespace, stdout: TextIO) -> bool:
    if not getattr(args, "stream", False):
        return False
    command = _command_name(args)
    if command == "job.wait":
        emit_ndjson([_job_wait_terminal_event(envelope)], stdout)
        return True
    if command == "job.diagnose":
        event_type = "error" if envelope.status == "failure" else "result"
        emit_ndjson([{"type": event_type, **envelope.to_dict()}], stdout)
        stdout.flush()
        return True
    return False


def _is_job_command(args: argparse.Namespace) -> bool:
    return _command_name(args).startswith("job.")


def _job_uses_default_json(args: argparse.Namespace) -> bool:
    return _is_job_command(args) and getattr(args, "format", None) is None


def _prepare_job_failure_envelope(
    envelope: Envelope,
    args: argparse.Namespace,
) -> None:
    """Attach exact job scope and command-family recovery to early failures."""
    job_id = getattr(args, "job_id", None)
    project = getattr(args, "project", None)
    envelope.data = {"job_id": job_id} if job_id else {}
    envelope.metadata = {
        key: value
        for key, value in {
            "job_id": job_id,
            "project": project,
            "logview": getattr(envelope.error, "logview", None),
        }.items()
        if value is not None
    }
    metadata = {"job_id": job_id, "project": project}
    error_code = getattr(envelope.error, "code", None)
    warnings = list(getattr(envelope.agent_hints, "warnings", []) or [])
    if error_code == "NOT_FOUND":
        actions = [action("job.list", metadata=metadata)]
        if envelope.error is not None:
            cli = current_cli_entry_point()
            project_flag = f" --project {shlex.quote(project)}" if project else ""
            envelope.error.recovery_steps = [
                f"List visible jobs in the same scope: {cli} job list{project_flag} --json",
                "Verify the job ID and project from the original submission response.",
            ]
    elif error_code == "MANAGED_DIAGNOSIS_ATTEMPTED":
        actions = []
    else:
        actions = [
            action(name, data={"job_id": job_id}, metadata=metadata)
            for name in ("job.status", "job.wait", "job.diagnose")
            if job_id
        ]
    envelope.agent_hints = AgentHints(actions=actions, warnings=warnings)


def _job_list_source_flags(args: argparse.Namespace) -> bool:
    return any((args.start, args.end, args.quota, args.anchor_instance, args.instance_id,
                args.status, args.job_type, args.cursor))
