"""Query command registration and handlers."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import TYPE_CHECKING, TextIO

from ..commands.registry import _make_parser, nonneg_int, positive_int
from ..exceptions import ValidationError
from ..presentation.help_format import AliyunRawTextFormatter
from ..presentation.results import (
    _emit_envelope,
    _OutputFormatError,
    _prepare_output_path,
    _publish_result_output,
)
from ..runtime.invocation import current_cli_entry_point
from ..sql.input import read_sql_input
from .options import _query_route

if TYPE_CHECKING:
    from ..app import MaxCApp


def register(subparsers):
    cli_name = current_cli_entry_point()
    query_parser = _make_parser(
        subparsers,
        "query",
        "query",
        help="Run or inspect a MaxCompute SQL statement",
        description=(
            "Run, estimate, or explain a MaxCompute SQL statement. "
            "SQL not proven read-only requires explicit --force.\n"
            "Usage:\n"
            f"  {cli_name} query \"SELECT 1\"             # default: run\n"
            f"  {cli_name} query run \"SELECT 1\"         # explicit run\n"
            f"  {cli_name} query cost \"SELECT 1\"        # submit a SQLCost estimate task\n"
            f"  {cli_name} query explain \"SELECT 1\"     # show plan\n"
            f"  {cli_name} query validate \"SELECT 1\"    # compile and verify\n"
            "\n"
            "Legacy usage (--mode is deprecated):\n"
            f"  {cli_name} query \"SELECT 1\" --mode cost"
        ),
        formatter_class=AliyunRawTextFormatter,
    )
    query_parser.add_argument("sql_parts", nargs="*", help="MaxCompute SQL statement")
    query_parser.add_argument("--file", help="Read SQL from file")
    query_parser.add_argument("--stdin", action="store_true", help="Read SQL from stdin")
    query_parser.add_argument("--project", help="Target MaxCompute project")
    query_parser.add_argument("--schema", help="Exact default schema for this SQL statement")
    query_parser.add_argument(
        "--mode",
        choices=["run", "cost", "explain"],
        default="run",
        help=argparse.SUPPRESS,  # Deprecated: use subcommand style instead (maxc query cost "SQL")
    )
    query_parser.add_argument("--json", action="store_true", help="Output as JSON envelope")
    query_parser.add_argument("--max-rows", type=positive_int, default=100, help="Maximum rows to return (default: 100)")
    query_parser.add_argument("--page-size", type=positive_int, help="Rows per page for pagination")
    query_parser.add_argument("--cursor", help="Pagination cursor from previous response")
    query_parser.add_argument("--output", help="Write output to file")
    query_parser.add_argument("--output-format", choices=["table", "json", "csv", "ndjson"], help="Output file format")
    query_parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Replace an existing --output file (default: fail without running the query)",
    )
    query_parser.add_argument("--wait", type=nonneg_int, default=10,
                              help="Seconds to poll before promoting to async (default: 10). --wait 0 returns job_id immediately.")
    query_parser.add_argument("--dry-run", action="store_true", help="Submit a SQLCost task without running the query")
    query_parser.add_argument("--cost-check", type=float, help="Submit a SQLCost task first and abort above this threshold (CU)")
    query_parser.add_argument("--idempotency-key", help="Deduplication key for retries")
    # Kept parseable for compatibility, but hidden because resumable remote
    # execution rejects automatic retries to avoid duplicate submissions.
    query_parser.add_argument("--retry-on", default="", help=argparse.SUPPRESS)
    query_parser.add_argument("--max-retries", type=nonneg_int, default=0, help=argparse.SUPPRESS)
    query_parser.add_argument(
        "--retry-backoff",
        choices=["fixed", "exponential"],
        default="fixed",
        help=argparse.SUPPRESS,
    )
    query_parser.add_argument("--mcqa", action="store_true", default=None, help="Run query via MCQA v1")
    query_parser.add_argument("--maxqa", action="store_true", default=False, help="Run query via MCQA v2")
    query_parser.add_argument("--no-mcqa", action="store_true", default=False, help="Disable MCQA for this query")
    query_parser.add_argument("--mcqa-version", choices=["v1", "v2"], help="MCQA version to use")
    query_parser.add_argument("--quota", help="MCQA v2 quota name")
    query_parser.add_argument("--mcqa-fallback", dest="mcqa_fallback", action="store_true", default=None, help="Allow MCQA queries to fall back to offline mode")
    query_parser.add_argument("--no-mcqa-fallback", dest="mcqa_fallback", action="store_false", help="Do not fall back to offline mode when MCQA fails")
    query_parser.add_argument(
        "--force",
        action="store_true",
        default=False,
        help="Allow one explicitly authorized non-read SQL statement (never inferred from a read request)",
    )
    query_parser.set_defaults(handler=_handle_query)


def scoped_sql(sql: str, schema: str | None) -> str:
    """Apply the same schema and SET conflict checks to run, submit and analysis."""
    if schema is not None:
        import re

        from ..sql.settings import SettingParser

        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,254}", schema):
            raise ValidationError("--schema requires an exact schema identifier.")
        parsed = SettingParser.parse(sql)
        scoped_settings = {"odps.namespace.schema": "true", "odps.default.schema": schema}
        observed = {key.lower(): value for key, value in parsed.settings.items()}
        if any(key in observed and observed[key] != value for key, value in scoped_settings.items()):
            raise ValidationError("The SQL SET scope conflicts with --schema.")
        missing = (f"SET {key}={value}; " for key, value in scoped_settings.items() if key not in observed)
        sql = "".join(missing) + sql
    return sql


def _handle_query(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    from ..runtime.managed_shell import require_native_sql

    mode, sql_parts = _resolve_query_mode(args)
    if mode == "run":
        require_native_sql()
    args.resolved_command = "query" if mode == "run" else f"query.{mode}"
    sql = read_sql_input(
        sql_parts,
        file_path=args.file,
        use_stdin=args.stdin,
        stdin_text=sys.stdin.read() if args.stdin else None,
    )
    sql = scoped_sql(sql, args.schema)
    output_path: Path | None = None
    if mode == "cost":
        _validate_query_analysis_args(args, mode)
        envelope = app.query_cost(sql=sql, project=args.project, force=args.force)
    elif mode == "explain":
        _validate_query_analysis_args(args, mode)
        envelope = app.query_explain(sql=sql, project=args.project, force=args.force)
    elif mode == "validate":
        _validate_query_analysis_args(args, mode)
        if args.force:
            raise ValidationError("query validate compiles without executing and does not accept --force.")
        envelope = app.query_validate(sql=sql, project=args.project)
    else:
        # Validate the publication target before the query can submit remote
        # work. Analysis modes reject --output and therefore must not create a
        # local directory or preflight file on their error path.
        if args.output:
            output_path = _prepare_output_path(
                args.output,
                overwrite=args.overwrite,
            )
        retry_on = [item.strip() for item in args.retry_on.split(",") if item.strip()]
        if retry_on or args.max_retries or args.retry_backoff != "fixed":
            raise ValidationError(
                "Automatic query retry flags are not supported by resumable remote execution.",
                suggestion=(
                    "Remove --retry-on, --max-retries, and --retry-backoff. "
                    "Use the returned job_id to inspect the original submission before deciding whether to retry."
                ),
            )
        envelope = app.query(
            command="query",
            sql=sql,
            project=args.project,
            max_rows=_query_page_size(args),
            cursor=args.cursor,
            dry_run=args.dry_run,
            wait=args.wait,
            cost_check=args.cost_check,
            idempotency_key=args.idempotency_key,
            retry_on=retry_on,
            max_retries=args.max_retries,
            force=args.force,
            mcqa=args.mcqa,
            maxqa=args.maxqa,
            no_mcqa=args.no_mcqa,
            mcqa_version=args.mcqa_version,
            quota=args.quota,
            mcqa_fallback=args.mcqa_fallback,
        )
    if output_path is not None:
        output_format = _query_output_format(args)
        publication_failed = _publish_result_output(
            envelope,
            output_path,
            output_format,
            overwrite=args.overwrite,
            max_rows=_query_page_size(args),
            operation="query",
        )
        if publication_failed:
            app.log(
                envelope.command,
                envelope.status,
                envelope.metadata,
                error=envelope.error.to_dict() if envelope.error else None,
            )
    _emit_envelope(
        envelope,
        args=args,
        stdout=stdout,
        default_format=_query_default_format(app, mode),
    )




def _resolve_query_mode(args: argparse.Namespace) -> tuple[str, list[str]]:
    mode, sql_parts = _query_route(args)
    if getattr(args, "mode", "run") != "run":
        import warnings
        warnings.warn(
            "`--mode` is deprecated. Use subcommand style: `maxc query cost \"SQL\"` instead of `maxc query \"SQL\" --mode cost`.",
            DeprecationWarning,
            stacklevel=3,
        )
    return mode, list(sql_parts)


def _validate_query_analysis_args(args: argparse.Namespace, mode: str) -> None:
    unsupported = []
    if args.dry_run:
        unsupported.append("--dry-run")
    if args.cursor:
        unsupported.append("--cursor")
    if args.output:
        unsupported.append("--output")
    if args.output_format:
        unsupported.append("--output-format")
    if getattr(args, "wait", 10) != 10:
        unsupported.append("--wait")
    if getattr(args, "max_rows", 100) != 100:
        unsupported.append("--max-rows")
    if getattr(args, "page_size", None) is not None:
        unsupported.append("--page-size")
    if getattr(args, "cost_check", None) is not None:
        unsupported.append("--cost-check")
    if getattr(args, "idempotency_key", None):
        unsupported.append("--idempotency-key")
    if getattr(args, "retry_on", "") != "":
        unsupported.append("--retry-on")
    if getattr(args, "max_retries", 0) != 0:
        unsupported.append("--max-retries")
    if getattr(args, "retry_backoff", "fixed") != "fixed":
        unsupported.append("--retry-backoff")
    if getattr(args, "mcqa", None) is True:
        unsupported.append("--mcqa")
    if getattr(args, "maxqa", False):
        unsupported.append("--maxqa")
    if getattr(args, "no_mcqa", False):
        unsupported.append("--no-mcqa")
    if getattr(args, "mcqa_version", None):
        unsupported.append("--mcqa-version")
    if getattr(args, "quota", None):
        unsupported.append("--quota")
    if getattr(args, "mcqa_fallback", None) is not None:
        unsupported.append("--mcqa-fallback/--no-mcqa-fallback")
    if unsupported:
        raise ValidationError(
            f"{', '.join(unsupported)} cannot be combined with `query {mode}`."
        )
    if args.format in {"csv", "ndjson"}:
        raise _OutputFormatError(
            "`query cost` and `query explain` return analysis objects and cannot use "
            f"`--format {args.format}`.",
            suggestion="Use --format json or --format table for query analysis.",
        )


def _query_page_size(args: argparse.Namespace) -> int:
    return args.page_size if args.page_size is not None else args.max_rows


def _query_output_format(args: argparse.Namespace) -> str:
    if args.output_format:
        return args.output_format
    if args.output:
        suffix = Path(args.output).suffix.lower()
        if suffix == ".csv":
            return "csv"
        if suffix == ".ndjson":
            return "ndjson"
        if suffix == ".table":
            return "table"
    if args.format in {"json", "csv", "ndjson", "table"}:
        return args.format
    return "json"


def _query_default_format(app: MaxCApp, mode: str) -> str:
    if mode == "run":
        return app.config.default_format
    return "table"
