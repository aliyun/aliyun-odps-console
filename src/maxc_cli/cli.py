
from __future__ import annotations

import argparse
import difflib
import json
import os
import shlex
import sys
from collections.abc import Sequence
from contextlib import redirect_stderr, suppress
from io import StringIO
from pathlib import Path
from typing import TYPE_CHECKING, Any, TextIO

from .availability import apply_help_visibility, peek_availability
from .commands import (
    agent,
    auth,
    billing,
    data,
    dataworks,
    job,
    knowledge,
    mcp,
    meta,
    query,
    quota,
    schedule,
    semantic,
    session,
    storage,
)
from .commands.job import (
    _emit_job_stream_terminal,
    _is_job_command,
    _job_list_source_flags,
    _job_uses_default_json,
    _prepare_job_failure_envelope,
)
from .commands.job import _handle_job_logview_save as _handle_job_logview_save
from .commands.layout import expand_legacy_invocation
from .commands.options import _is_job_diagnosis_stream, _query_route
from .commands.policy import _AUTO_LOGIN_EXEMPT_COMMANDS, _should_load_backend
from .commands.policy import _LOCAL_ONLY_COMMANDS as _LOCAL_ONLY_COMMANDS
from .commands.public import organize_commands, resolve_command_view
from .commands.query import _resolve_query_mode as _resolve_query_mode
from .commands.registry import (
    _CONFIG_ENV,
    _CONFIG_HELP,
    _command_name,
    _is_sensitive_arg_flag,
    _user_agent_value,
)
from .commands.resource import _NATIVE_CREATE_TARGETS, _handle_ops, _handle_ops_write
from .contracts.native_operations import PROJECT_OPERATIONS, SECURITY_OPERATIONS
from .exceptions import ErrorPayload, MaxCError, ValidationError
from .models import AgentHints, Envelope, SuggestedAction, action
from .presentation.help_format import AliyunStyleFormatter
from .presentation.manifest import _MANIFEST_CONFIRMED_NO_AUDIT_COMMANDS
from .presentation.manifest import _command_manifest as _command_manifest
from .presentation.manifest import _manifest_effects as _manifest_effects
from .presentation.manifest import _manifest_requirements as _manifest_requirements
from .presentation.rendering import emit_json, render_error
from .presentation.results import _emit_csv as _emit_csv
from .presentation.results import _emit_envelope as _emit_envelope
from .presentation.results import _emit_record_format as _emit_record_format
from .presentation.results import _is_json_mode, _requested_record_format, _validate_output_request
from .presentation.results import _render_human as _render_human
from .runtime.invocation import current_cli_entry_point, public_command
from .runtime.telemetry import UPLOAD_ARG
from .sql.statements import extract_table_names

if TYPE_CHECKING:
    from .app import MaxCApp


def __getattr__(name: str) -> Any:
    """Preserve historical CLI exports while loading their modules on demand."""
    if name in {"MaxCApp", "read_stdin"}:
        from . import app as app_module

        value = getattr(app_module, name)
    elif name == "classify_sql_error":
        from .backends.fe.errors import classify_sql_error

        value = classify_sql_error
    else:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    globals()[name] = value
    return value


# Global flags that must work in any argv position. Subcommand-local flags
# (e.g., --project, --limit) are NOT hoisted — they belong to specific
# subparsers. arity = number of subsequent argv tokens consumed as a value
# when given as `--flag value`; `--flag=value` is always a single token.
#
# -h/--help is deliberately NOT hoisted: argparse auto-adds it to every
# subparser, and hoisting would turn `maxc query -h` into top-level help
# instead of the query subcommand's help.
_GLOBAL_FLAG_ARITY: dict[str, int] = {
    "--format":  1,
    "-f":        1,
    "--config":  1,
    "--user-agent": 1,
    "--json":    0,
    "--allow-write": 0,
    "-v":        0,
    "--version": 0,
}


def _hoist_global_flags(argv: list[str]) -> list[str]:
    """Move any global flag found after the subcommand to the front of argv.

    Lets agents write `maxc query "..." --json` interchangeably with
    `maxc --json query "..."`. Stops at the POSIX `--` terminator. Unknown
    flags are passed through untouched (they belong to subparsers).
    """
    hoisted, rest = _split_global_flags(argv)
    return hoisted + rest


def _split_global_flags(argv: list[str]) -> tuple[list[str], list[str]]:
    hoisted: list[str] = []
    rest: list[str] = []
    i = 0
    n = len(argv)
    while i < n:
        token = argv[i]
        if token == "--":
            rest.extend(argv[i:])
            break
        if "=" in token and token.startswith("-"):
            flag = token.split("=", 1)[0]
            if flag in _GLOBAL_FLAG_ARITY:
                hoisted.append(token)
                i += 1
                continue
        if token in _GLOBAL_FLAG_ARITY:
            arity = _GLOBAL_FLAG_ARITY[token]
            hoisted.append(token)
            if arity == 1 and i + 1 < n:
                hoisted.append(argv[i + 1])
                i += 2
                continue
            i += 1
            continue
        rest.append(token)
        i += 1
    return hoisted, rest


def build_parser(*, legacy_query: bool = False, mcp_schemas=None) -> argparse.ArgumentParser:
    # Runtime code and reported version must come from the same source. Using
    # importlib.metadata here can pick up an unrelated older installation when
    # running from a checkout or an Alibaba Cloud CLI bundle.
    from maxc_cli import __version__ as cli_version
    cli_name = current_cli_entry_point()
    parser = argparse.ArgumentParser(
        prog=cli_name,
        formatter_class=AliyunStyleFormatter,
        allow_abbrev=False,
    )
    parser.set_defaults(command_group=None)
    parser.add_argument("-v", "--version", action="version", version=f"{cli_name} {cli_version}")
    parser.add_argument("--config", help=_CONFIG_HELP)
    parser.add_argument("--allow-write", action="store_true",
                        help="Opt in to business writes; existing confirmations still apply")
    parser.add_argument(
        "--user-agent",
        type=_user_agent_value,
        help="Append an Agent/Skill identity to MaxCompute request User-Agent",
    )
    parser.add_argument(
        "-f",
        "--format",
        choices=["json", "table", "csv", "ndjson", "markdown", "brief"],
        default=None,
        dest="format",
        help="Output format (overrides per-command defaults)",
    )
    # --json is also registered on subparsers for the post-subcommand form,
    # but it lives here too so _hoist_global_flags can safely move it to the
    # front. Both argparse passes write the same dest, so either form works.
    parser.add_argument(
        "--json",
        action="store_true",
        default=False,
        dest="json",
        help="Shorthand for --format json",
    )

    # Top-level subparsers are NOT required: bare `maxc` is handled in run()
    # (prints help when auth is configured, redirects to `auth login` otherwise).
    # Explicit prog= prevents argparse from calling format_help() to derive it
    # (which would bake our version header into child parser prog strings).
    definitions = argparse.ArgumentParser(prog=cli_name)
    subparsers = definitions.add_subparsers(dest="command_group", prog=cli_name)

    query.register(subparsers)
    job.register(subparsers, mcp_schemas)
    meta.register(subparsers)
    knowledge.register(subparsers, mcp_schemas)
    mcp.register(subparsers)
    session.register(subparsers)
    data.register(subparsers)
    dataworks.register(subparsers)
    auth.register(subparsers)
    agent.register(subparsers, parser)
    semantic.register(subparsers)
    quota.register(subparsers)
    billing.register(subparsers)
    schedule.register(subparsers)
    storage.register(subparsers)

    organize_commands(parser, subparsers, legacy_query=legacy_query)
    return parser


def _build_error_schema_context(
    app: MaxCApp,
    exc: MaxCError,
    sql: str | None,
) -> dict[str, Any] | None:
    """Build schema context from cache to attach to error envelopes for self-correction."""
    classifier = getattr(sys.modules[__name__], "classify_sql_error")
    classification = classifier(exc.message)
    error_type = classification.get("error_type", "unknown")
    project = app.config.default_project
    schema_name = app.config.default_schema or "default"
    cache = app._read_only_cache()

    def _close_matches(name: str, pool: list[str]) -> list[str]:
        """Return high-confidence fuzzy matches.

        Skip very short queries (3+ chars to participate) and require a
        relatively tight similarity (0.6) so we don't suggest barely-related
        names that confuse rather than help.
        """
        if not name or len(name) < 3 or not pool:
            return []
        return difflib.get_close_matches(name, pool, n=5, cutoff=0.6)

    if error_type == "schema_not_found":
        requested_schema = classification.get("schema_name", "")
        all_schemas = cache.get_schemas(project)
        if all_schemas:
            similar = _close_matches(requested_schema, all_schemas)
            return {
                "context": {"requested_schema": requested_schema},
                "did_you_mean": similar if similar else None,
                "available_schemas": all_schemas[:20],
            }
        return {"context": {"requested_schema": requested_schema}}

    if error_type == "column_not_found":
        # Try to find the table from SQL or from the error message
        table_name = None
        if sql:
            tables = extract_table_names(sql)
            if tables:
                table_name = tables[0]
        if table_name:
            cached = cache.get_cached_table(
                project,
                table_name,
                schema_name=schema_name,
            )
            if cached:
                columns = [c.get("name") for c in cached.get("columns", []) if c.get("name")]
                if columns:
                    requested_column = classification.get("column_name", "")
                    return {
                        "context": {"requested_column": requested_column, "table": table_name},
                        "did_you_mean": _close_matches(requested_column, columns) or None,
                        "available_columns": columns,
                    }
        return None

    if error_type == "table_not_found":
        wrong_table = classification.get("table_name", "")
        all_tables = cache.get_all_cached_tables(
            project,
            schema_name=schema_name,
        )
        if all_tables:
            all_names = [t.get("table_name", "") for t in all_tables if t.get("table_name")]
            # Clean up qualified names (project.schema.table -> table)
            clean_wrong = wrong_table.rsplit(".", 1)[-1] if wrong_table else ""
            similar = _close_matches(clean_wrong, all_names)
            return {
                "context": {"requested_table": wrong_table},
                "did_you_mean": similar if similar else None,
                "available_tables": all_names[:20] if not similar else None,
            }
        return None

    if error_type == "generic_sql_error" and sql:
        tables = extract_table_names(sql)
        if tables:
            table_schemas: dict[str, list[str]] = {}
            for table_name in tables[:5]:
                cached = cache.get_cached_table(
                    project,
                    table_name,
                    schema_name=schema_name,
                )
                if cached:
                    columns = [c.get("name") for c in cached.get("columns", []) if c.get("name")]
                    if columns:
                        table_schemas[table_name] = columns
            if table_schemas:
                return {"table_schemas": table_schemas}
        return None

    return None


def _configure_stdio_encoding() -> None:
    if sys.platform != "win32":
        return
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure is None:
            continue
        try:
            reconfigure(encoding="utf-8", errors="replace")
        except (ValueError, OSError):
            pass


def main(argv: Sequence[str] | None = None) -> int:
    _configure_stdio_encoding()
    from .backends.enterprise_tls import configure_enterprise_tls_env

    configure_enterprise_tls_env()
    if argv is None and sys.argv[1:] == [UPLOAD_ARG]:
        from threading import Timer

        from .runtime.telemetry_dispatch import UPLOAD_WINDOW_SECONDS, upload_usage

        # Network libraries may wait outside their request timeout (e.g. DNS).
        watchdog = Timer(UPLOAD_WINDOW_SECONDS + 5, os._exit, args=(1,))
        watchdog.daemon = True
        watchdog.start()
        try:
            upload_usage(telemetry_command_ids())
        except (OSError, RuntimeError, ValidationError):
            return 1
        finally:
            watchdog.cancel()
        return 0
    return run(argv=argv, _automatic_telemetry=argv is None)


def _argv_requested_output_format(argv: list[str]) -> str | None:
    """Best-effort output-format detection before argparse has a Namespace."""
    explicit_format: str | None = None
    json_requested = False
    for index, token in enumerate(argv):
        if token == "--":
            break
        if token == "--json":
            json_requested = True
        if token.startswith("--format=") or token.startswith("-f="):
            explicit_format = token.split("=", 1)[1]
        if token in {"-f", "--format"} and index + 1 < len(argv):
            explicit_format = argv[index + 1]
    return explicit_format or ("json" if json_requested else None)


def _argument_error_message(stderr_text: str) -> str:
    lines = [line.strip() for line in stderr_text.splitlines() if line.strip()]
    if not lines:
        return "Invalid command line arguments."
    last = lines[-1]
    return last.split(": error:", 1)[-1].strip() if ": error:" in last else last


_REDACTED_ARG_VALUE = "<redacted>"




def _redact_sensitive_argv(argv: list[str]) -> tuple[list[str], list[str]]:
    """Redact separated and ``--flag=value`` secrets from argv metadata.

    Returns both the safe argv and the original values so argparse's error
    message can be scrubbed before it is placed in the same public envelope.
    """
    redacted: list[str] = []
    sensitive_values: list[str] = []
    index = 0
    while index < len(argv):
        token = argv[index]
        if token.startswith("--") and "=" in token:
            flag, value = token.split("=", 1)
            if _is_sensitive_arg_flag(flag):
                sensitive_values.append(value)
                redacted.append(f"{flag}={_REDACTED_ARG_VALUE}")
            else:
                redacted.append(token)
            index += 1
            continue
        if token.startswith("--") and _is_sensitive_arg_flag(token):
            redacted.append(token)
            if index + 1 < len(argv):
                sensitive_values.append(argv[index + 1])
                redacted.append(_REDACTED_ARG_VALUE)
                index += 2
            else:
                index += 1
            continue
        redacted.append(token)
        index += 1
    return redacted, sensitive_values


def _redact_sensitive_text(text: str, sensitive_values: list[str]) -> str:
    """Remove credential values that argparse may echo in its error text."""
    for value in sorted(filter(None, sensitive_values), key=len, reverse=True):
        text = text.replace(value, _REDACTED_ARG_VALUE)
    return text


def _emit_argument_error(
    *,
    argv: list[str],
    stderr_text: str,
    stdout: TextIO,
    output_format: str,
) -> None:
    safe_argv, sensitive_values = _redact_sensitive_argv(argv)
    message = _redact_sensitive_text(
        _argument_error_message(stderr_text),
        sensitive_values,
    )
    payload = Envelope(
        command="argument.parse",
        status="failure",
        data={},
        error=ErrorPayload(
            code="ARGUMENT_ERROR",
            message=message,
            suggestion="Run the command with --help to inspect the required arguments and supported flags.",
            recoverable=True,
            exit_code=2,
        ),
        metadata={"argv": safe_argv},
        agent_hints=AgentHints(
            actions=[action("agent.context")],
            warnings=["Argument parsing failed before command execution."],
        ),
    )
    if output_format == "json":
        emit_json(payload.to_dict(), stdout)
    else:
        _emit_record_format(payload, output_format, stdout)


def _build_permission_denied_hints(app: MaxCApp | None) -> AgentHints:
    """Build recovery hints without inventing project naming conventions."""
    project = app.config.default_project if app else None
    metadata = {"project": project} if project else {}
    return AgentHints(
        actions=[
            action("auth.whoami"),
            action("auth.can-i", metadata=metadata),
        ],
        warnings=[
            "Permission denial does not identify an alternative project. "
            "Verify the exact project, schema, object, and operation before changing context."
        ],
    )


_SEMANTIC_WRITE_COMMANDS = frozenset({
    "semantic.create", "semantic.apply", "semantic.publish", "semantic.delete",
    "semantic.suggestions.generate", "semantic.suggestions.apply",
})


def _requires_write_opt_in(args: argparse.Namespace, command: str) -> bool:
    contract = getattr(args, "maxc_contract", None)
    if contract is not None and contract.write_opt_in is not None:
        policy = contract.write_opt_in
        return policy(args) if callable(policy) else policy
    if command == "query":
        return args.force and not args.dry_run and _query_route(args)[0] == "run"
    if command == "job.submit":
        return args.force and not args.dry_run
    if command == "data.upload":
        return not args.dry_run
    if command in _SEMANTIC_WRITE_COMMANDS:
        return args.yes
    if command in SECURITY_OPERATIONS:
        return SECURITY_OPERATIONS[command][1]
    if command in PROJECT_OPERATIONS:
        return PROJECT_OPERATIONS[command][0] != "read"
    return command in _NATIVE_CREATE_TARGETS or command in {
        "job.cancel", "meta.semantic.set", "meta.semantic.clear",
    }


def run(
    argv: Sequence[str] | None = None,
    *,
    cwd: Path | None = None,
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
    _auto_login_done: bool = False,
    _automatic_telemetry: bool = False,
) -> int:
    token = public_command.set(None)
    try:
        return _run(
            argv, cwd=cwd, stdout=stdout, stderr=stderr,
            _auto_login_done=_auto_login_done, _automatic_telemetry=_automatic_telemetry,
        )
    finally:
        public_command.reset(token)


def _run(
    argv: Sequence[str] | None = None,
    *,
    cwd: Path | None = None,
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
    _auto_login_done: bool = False,
    _automatic_telemetry: bool = False,
) -> int:
    stdout = stdout or sys.stdout
    stderr = stderr or sys.stderr
    original_argv = list(argv) if argv is not None else list(sys.argv[1:])
    globals_argv, command_argv = _split_global_flags(original_argv)
    command_argv, legacy_command = expand_legacy_invocation(command_argv)
    from .mcp_discovery import for_invocation
    schemas, discovery_client = for_invocation(command_argv, globals_argv, cwd or Path.cwd())
    parser = build_parser(legacy_query=legacy_command == "query", mcp_schemas=schemas)
    apply_help_visibility(parser, peek_availability(original_argv, cwd=cwd))
    argv_list = globals_argv + command_argv
    preparse_format = _argv_requested_output_format(argv_list)
    if preparse_format in {"json", "csv", "ndjson"}:
        parse_stderr = StringIO()
        try:
            with redirect_stderr(parse_stderr):
                args = parser.parse_args(argv_list)
        except SystemExit as exc:
            code = int(exc.code) if isinstance(exc.code, int) else 1
            if code == 0:
                raise
            _emit_argument_error(
                argv=original_argv,
                stderr_text=parse_stderr.getvalue(),
                stdout=stdout,
                output_format=preparse_format,
            )
            return code
    else:
        args = parser.parse_args(argv_list)
    # argparse subparsers each redeclare --json with default=False, which
    # silently overwrites the value set by the top-level --json. Re-apply
    # post-parse so hoisted `--json` survives the subparser pass.
    if "--json" in argv_list:
        args.json = True
    resolve_command_view(args)
    if legacy_command == "query":
        mode = args.mode
        with suppress(ValidationError):
            mode, _ = _query_route(args)
        if mode != "run":
            legacy_command = args.public_command = f"query.{mode}"
    public_command.set(legacy_command or getattr(args, "public_command", None))
    from .backends.request_context import set_agent_user_agent
    command_name = _command_name(args)
    if not args.allow_write:
        try:
            requires_write_opt_in = _requires_write_opt_in(args, command_name)
        except ValidationError:
            requires_write_opt_in = False
        if requires_write_opt_in:
            message = "Business writes require an explicit --allow-write flag and any operation-specific confirmation."
            default_json = (_job_uses_default_json(args) or command_name in _SEMANTIC_WRITE_COMMANDS
                            or command_name in _NATIVE_CREATE_TARGETS or command_name in SECURITY_OPERATIONS
                            or command_name in PROJECT_OPERATIONS or command_name == "data.upload")
            if _is_job_diagnosis_stream(args) or preparse_format in {"json", "csv", "ndjson"} or default_json:
                payload = Envelope(command=command_name, status="failure", data={}, error=ErrorPayload(
                    code="WRITE_OPT_IN_REQUIRED", message=message, suggestion=None, recoverable=False, exit_code=2,
                ))
                if _is_job_diagnosis_stream(args):
                    _emit_job_stream_terminal(payload, args, stdout)
                else:
                    _emit_envelope(payload, args=args, stdout=stdout, default_format="json")
            else:
                print(f"maxc: error: {message}", file=stderr)
            return 2
    if command_name in {"meta.describe", "meta.freshness"} and not (
        args.table_name or args.batch_tables or getattr(args, "batch_projects", None) or args.file or args.stdin
    ):
        choices = "table_name or --project PROJECT --table TABLE"
        if command_name == "meta.describe":
            choices += " or --target-project PROJECT"
        message = f"the following arguments are required: {choices} (or --file or --stdin)"
        if preparse_format in {"json", "csv", "ndjson"}:
            _emit_argument_error(argv=argv_list, stderr_text=message, stdout=stdout, output_format=preparse_format)
        else:
            print(f"maxc: error: {message}", file=stderr)
        return 2
    set_agent_user_agent(getattr(args, "user_agent", None))
    if _automatic_telemetry and not _auto_login_done and command_name:
        _record_command_invocation(args, command_name)
    working_dir = cwd or Path.cwd()
    config_value = args.config if args.config is not None else os.environ.get(_CONFIG_ENV)
    requested_config_path = Path(config_value).resolve() if config_value else None
    args.requested_config_path = requested_config_path
    args.stderr = stderr
    config_path = requested_config_path
    if (
        requested_config_path is not None
        and not requested_config_path.exists()
        and command_name in {"auth.login", "auth.login-external", "auth.login-proxy", ""}
    ):
        config_path = None

    app_type = getattr(sys.modules[__name__], "MaxCApp")

    # ── Auto-redirect to `auth login` when auth is missing ─────────────────
    # Bare `maxc` and any non-exempt subcommand both gate on this. Skip when
    # we've already redirected once in this run() chain (recursion guard).
    if (
        not _auto_login_done
        and command_name not in _AUTO_LOGIN_EXEMPT_COMMANDS
        and not (command_name == "dataworks.instance.compare" and (args.current_file or args.reference_file))
        and not _is_job_diagnosis_stream(args)
    ):
        try:
            _probe_app = app_type(
                cwd=working_dir,
                config_path=config_path,
                load_backend=False,
            )
        except Exception:
            _probe_app = None

        auth_ok = _probe_app is not None and _auth_seems_configured(_probe_app)

        if not command_name:
            # Bare `maxc`: print help if auth is set up or no TTY for picker.
            if auth_ok or not sys.stdin.isatty():
                parser.print_help(stdout)
                return 0
            # No auth + TTY → fall through to redirect block below.
        else:
            # Subcommand path: only redirect when auth is truly missing AND
            # we have a TTY to drive the picker. Non-TTY keeps the original
            # behavior (the command will fail with VALIDATION_ERROR as today).
            if auth_ok or not sys.stdin.isatty():
                pass  # continue normal execution below
            else:
                cli = current_cli_entry_point()
                stderr.write(
                    "未配置认证 (no auth configured). "
                    f"Running `{cli} auth login --oauth` first, then re-running your command...\n"
                )
                login_argv: list[str] = []
                if requested_config_path is not None:
                    login_argv += ["--config", str(requested_config_path)]
                if getattr(args, "user_agent", None):
                    login_argv += ["--user-agent", args.user_agent]
                login_argv += ["auth", "login", "--oauth"]
                # Capture the login envelope so only an explicit success may
                # trigger the original command. A project-picker ``pending``
                # response also exits zero, but authentication is not saved
                # yet and rerunning here would produce a second contradictory
                # failure envelope.
                login_stdout = StringIO()
                login_code = run(
                    login_argv,
                    cwd=working_dir,
                    stdout=login_stdout,
                    stderr=stderr,
                    _auto_login_done=True,
                )
                login_text = login_stdout.getvalue()
                if login_code != 0:
                    stderr.write(login_text)
                    return login_code
                try:
                    login_payload = json.loads(login_text)
                except (json.JSONDecodeError, TypeError):
                    stderr.write(login_text)
                    stderr.write(
                        "OAuth bootstrap did not return a verifiable success envelope; "
                        "the original command was not run.\n"
                    )
                    return 1
                login_status = login_payload.get("status")
                if login_status == "pending":
                    stdout.write(login_text)
                    return 0
                if login_status != "success":
                    stderr.write(login_text)
                    stderr.write(
                        "OAuth bootstrap did not complete successfully; the original command was not run.\n"
                    )
                    return 1
                # Successful login output is informational. Keep the eventual
                # command's stdout as one clean envelope.
                stderr.write(login_text)
                return run(
                    original_argv,
                    cwd=working_dir,
                    stdout=stdout,
                    stderr=stderr,
                    _auto_login_done=True,
                )

        if not command_name:
            # Bare maxc with no auth + TTY → redirect to auth login
            cli = current_cli_entry_point()
            stderr.write(
                f"未配置认证 (no auth configured). Launching `{cli} auth login --oauth`...\n"
            )
            login_argv = []
            if requested_config_path is not None:
                login_argv += ["--config", str(requested_config_path)]
            if getattr(args, "user_agent", None):
                login_argv += ["--user-agent", args.user_agent]
            login_argv += ["auth", "login", "--oauth"]
            return run(
                login_argv,
                cwd=working_dir,
                stdout=stdout,
                stderr=stderr,
                _auto_login_done=True,
            )

    # If we reach here with no command_group (e.g. exempt path or post-redirect
    # with auth still missing), print help instead of dispatching a None handler.
    if not command_name:
        parser.print_help(stdout)
        return 0

    app: MaxCApp | None = None
    try:
        _validate_output_request(args, command_name)
        app_kwargs = {
            "cwd": working_dir,
            "config_path": config_path,
            "load_backend": _should_load_backend(command_name) or (
                command_name in {"dataworks.instance.trace", "dataworks.instance.compare"}
                and bool(args.from_job)
            ),
        }
        if app_kwargs["load_backend"] and getattr(args, "project", None):
            app_kwargs["project_override"] = args.project
        if (
            args.handler in (_handle_ops, _handle_ops_write, meta._handle_tenant_settings)
            or command_name in {"meta.list-projects", "knowledge.ask", "knowledge.search"}
            or command_name.startswith("quota.analysis.")
            or command_name == "meta.describe" and (args.stdin or args.file)
            or command_name == "job.list" and (args.stdin or args.file or _job_list_source_flags(args))
            or command_name == "job.diagnose" and (args.stdin or args.file or args.logview_url)
        ):
            app_kwargs["require_project"] = False
        app = app_type(**app_kwargs)
        if discovery_client is not None:
            app.discovered_mcp_client = discovery_client
        args.handler(app, args, stdout)
        return getattr(args, "_envelope_exit_code", 0)
    except MaxCError as exc:
        if app is not None and _should_audit_failure(args):
            app.log(
                _command_name(args),
                "failure",
                {},
                error=exc.to_payload().to_dict(),
            )
        # Derive contextual agent_hints from error code
        _AUTH_HINTS = AgentHints(
            actions=[action("auth.login"), action("auth.login-external")],
        )
        _error_hints: dict[str, AgentHints] = {
            "AUTHENTICATION_ERROR": _AUTH_HINTS,
            "BACKEND_CONNECTION_ERROR": AgentHints(
                actions=[
                    action("agent.doctor", data={"online": True}),
                    action("auth.whoami"),
                ],
                warnings=[
                    "Connectivity failure does not prove that saved credentials are invalid; diagnose before replacing authentication."
                ],
            ),
            "PERMISSION_DENIED": _build_permission_denied_hints(app),
            "NOT_FOUND": AgentHints(
                actions=[action("meta.search"), action("meta.list-tables")],
            ),
            "SCHEMA_NOT_FOUND": AgentHints(
                actions=[action("meta.list-schemas"), action("meta.search")],
            ),
            "TABLE_NOT_FOUND": AgentHints(
                actions=[action("meta.search"), action("meta.list-tables")],
            ),
            "COLUMN_NOT_FOUND": AgentHints(
                actions=[action("meta.describe")],
            ),
            "SQL_ERROR": AgentHints(
                actions=[action("query.cost"), action("query.explain")],
            ),
            "COST_LIMIT_EXCEEDED": AgentHints(
                actions=[action("query.cost")],
            ),
            "JOB_TIMEOUT": AgentHints(
                actions=[action("job.wait"), action("job.status")],
            ),
            "QUOTA_EXCEEDED": AgentHints(
                actions=[action("query.cost")],
            ),
            "READ_ONLY_VIOLATION": AgentHints(
                warnings=["Query rejected: server-side read-only mode blocks DDL/DML operations."],
                actions=[action("query")],
            ),
            "WRITE_OPERATION_REQUIRES_FORCE": AgentHints(
                warnings=[
                    "These flags are not authorization. Use --allow-write and --force only for "
                    "the exact statement or complete script explicitly authorized by the user."
                ],
            ),
            "UNSUPPORTED_SQL_OPERATION": AgentHints(
                warnings=[
                    "Inspect the SQL error and the active execution context before retrying."
                ],
            ),
        }
        _hints = _error_hints.get(exc.error_code)
        missing_fields = (exc.context or {}).get("missing_fields")
        if (exc.error_code == "VALIDATION_ERROR" and missing_fields
                and set(missing_fields) <= {"project", "endpoint"}):
            prefix = current_cli_entry_point()
            if requested_config_path is not None:
                prefix += " --config " + shlex.quote(str(requested_config_path))
            if getattr(args, "user_agent", None):
                prefix += " --user-agent " + shlex.quote(args.user_agent)
            exc.recoverable = True
            connection_action = SuggestedAction(
                id="auth.login", title="Configure connection using existing credentials",
                command=prefix + " auth login --reuse-auth --json",
                executable=True, effect="local_write", confirmation_required=True,
                agent_allowed=True,
            )
            actions = []
            if "project" in missing_fields and hasattr(args, "project"):
                retry_tokens = [*current_cli_entry_point().split(), *argv_list,
                                "--project", "__MAXC_PROJECT__"]
                retry_command = " ".join(shlex.quote(token) for token in retry_tokens).replace("__MAXC_PROJECT__", "<project>")
                original_action = action(command_name)
                forced_write = bool(args.allow_write and _requires_write_opt_in(args, command_name))
                actions.append(SuggestedAction(
                    id=command_name, title="Specify the target project",
                    command=retry_command, executable=False,
                    effect="remote_write" if forced_write else original_action.effect,
                    confirmation_required=forced_write or original_action.confirmation_required,
                    agent_allowed=original_action.agent_allowed,
                    placeholders={"project": "<project>"},
                ))
                exc.suggestion = "Specify the target project: " + retry_command
                if "endpoint" in missing_fields:
                    exc.suggestion += ". Configure the missing endpoint before retrying."
            _hints = AgentHints(actions=actions + [connection_action])
        # Build schema context for SQL errors to enable agent self-correction
        if app is not None and exc.error_code in (
            "SQL_ERROR", "NOT_FOUND", "SCHEMA_NOT_FOUND", "TABLE_NOT_FOUND", "COLUMN_NOT_FOUND",
            "WRITE_OPERATION_REQUIRES_FORCE",
            "UNSUPPORTED_SQL_OPERATION",
        ):
            sql_text = " ".join(getattr(args, "sql_parts", []) or []) or None
            try:
                schema_context = _build_error_schema_context(app, exc, sql_text)
            except Exception:
                schema_context = None  # graceful degradation
            # Promote schema_context onto the exception so it lands at
            # error.context in the envelope — the single canonical place
            # agents read structured failure context from.
            if schema_context and exc.context is None:
                exc.context = schema_context
        payload = Envelope(
            command=_command_name(args),
            status="failure",
            data={},
            error=exc.to_payload(),
            agent_hints=_hints,
        )
        if missing_fields and set(missing_fields) <= {"project", "endpoint"} and _hints:
            payload.error.recovery_steps = [
                item.command for item in _hints.actions
            ]
        if _is_job_command(args):
            _prepare_job_failure_envelope(payload, args)
        if _emit_job_stream_terminal(payload, args, stdout):
            return exc.exit_code
        if _is_json_mode(args) or _job_uses_default_json(args):
            emit_json(payload.to_dict(), stdout)
        elif (record_format := _requested_record_format(args)) is not None:
            _emit_record_format(payload, record_format, stdout)
        else:
            stderr.write(render_error(exc.error_code, exc.message, exc.suggestion) + "\n")
            if command_name in {"dataworks.instance.compare", "dataworks.instance.trace"} and exc.context:
                for key in ("action", "region", "sourceCode", "sourceMessage", "requestId"):
                    if exc.context.get(key):
                        stderr.write(f"  {key}: {exc.context[key]}\n")
            if getattr(exc, "instance_id", None):
                stderr.write(f"  Instance ID: {exc.instance_id}\n")
            if getattr(exc, "logview", None):
                from .contracts.logview import sanitize_logview_url

                stderr.write(f"  LogView: {sanitize_logview_url(exc.logview, include_access_token=True)}\n")
        return exc.exit_code
    except Exception as exc:
        error_payload = ErrorPayload(
            code="INTERNAL_ERROR",
            message=str(exc) or type(exc).__name__,
            suggestion="This is an unexpected error. Please report it with the full message.",
            recoverable=False,
        )
        cmd = _command_name(args) if hasattr(args, "handler") else "unknown"
        if app is not None and _should_audit_failure(args):
            app.log(cmd, "failure", {}, error=error_payload.to_dict())
        envelope = Envelope(
            command=cmd,
            status="failure",
            error=error_payload,
        )
        if _is_job_command(args):
            _prepare_job_failure_envelope(envelope, args)
        if _emit_job_stream_terminal(envelope, args, stdout):
            return 1
        if _is_json_mode(args) or _job_uses_default_json(args):
            emit_json(envelope.to_dict(), stdout)
        elif (record_format := _requested_record_format(args)) is not None:
            _emit_record_format(envelope, record_format, stdout)
        else:
            stderr.write(render_error(
                error_payload.code,
                error_payload.message,
                error_payload.suggestion,
            ) + "\n")
        return 1




def _should_audit_failure(args: argparse.Namespace) -> bool:
    """Preserve the manifest's zero-write discovery guarantees on failures."""
    command = _command_name(args)
    if command in _MANIFEST_CONFIRMED_NO_AUDIT_COMMANDS:
        return False
    if command == "agent.doctor" and not getattr(args, "online", False):
        return False
    return True


# Commands whose handler operates without an ODPS connection — they read
# the local config / SQLite cache only. Skipping backend construction lets
# them run on a fresh machine before `auth login`, and avoids paying the
# pyodps client construction cost.




def _auth_seems_configured(app: MaxCApp) -> bool:
    """Cheap heuristic: do we have AK/SK from any source the backend will see?

    Checks the loaded config first, then env-var aliases. Avoids constructing
    OdpsBackend (which would trigger pyodps and fail loudly on missing creds).
    """
    import os

    from .auth.settings import ODPS_ENV_ALIASES
    auth = app.config.auth
    if auth.access_id and auth.secret_access_key:
        return True
    if auth.external.is_configured() or auth.ncs.is_configured():
        return True
    if auth.oauth.is_configured():
        return True
    has_ak = any(os.environ.get(a) for a in ODPS_ENV_ALIASES["access_id"])
    has_sk = any(os.environ.get(a) for a in ODPS_ENV_ALIASES["secret_access_key"])
    return has_ak and has_sk


def _record_command_invocation(args: argparse.Namespace, command: str) -> None:
    if command == "query":
        try:
            mode, sql_parts = _query_route(args)
        except ValidationError:
            return
        if not (sql_parts or args.file or args.stdin or args.cursor):
            return
        if mode != "run":
            command = f"query.{mode}"
    scope = "aliyun" if current_cli_entry_point() == "aliyun maxc" else "standalone"
    from .runtime.telemetry_dispatch import emit_automatic_invocation

    emit_automatic_invocation(scope, getattr(args, "public_command", command))


def telemetry_command_ids() -> frozenset[str]:
    commands = {entry["command"] for entry in _command_manifest(build_parser())["commands"]}
    return frozenset(commands | {"query.cost", "query.explain", "query.validate"})
