"""Command options shared by dispatch and output validation."""

import argparse

from ..exceptions import ValidationError
from .registry import _command_name


def _query_route(args: argparse.Namespace) -> tuple[str, list[str]]:
    if getattr(args, "fixed_query_mode", None):
        return args.fixed_query_mode, args.sql_parts
    mode = args.mode
    sql_parts = args.sql_parts
    alias = sql_parts[0].lower() if sql_parts else ""
    if mode != "run":
        if alias in {"run", "cost", "explain", "validate"} and (len(sql_parts) > 1 or args.file or args.stdin):
            raise ValidationError("Do not combine query subcommands with `--mode`; use `maxc query cost \"SQL\"` instead.")
        return mode, sql_parts

    if alias in {"run", "cost", "explain", "validate"}:
        if len(sql_parts) > 1 or args.file or args.stdin:
            return alias, sql_parts[1:]
        # Alias with no SQL anywhere — caller meant the subcommand, not literal
        # SQL text. Surface a clean missing-SQL error instead of silently
        # treating the alias word as SQL.
        raise ValidationError(
            f"`query {alias}` requires SQL.",
            suggestion=(
                f"Provide SQL inline (`maxc query {alias} \"SELECT 1\"`), "
                f"via `--file`, or via `--stdin`."
            ),
        )
    return mode, sql_parts


def _requested_query_mode(args: argparse.Namespace) -> str:
    """Resolve only the query mode needed for pre-backend output validation."""
    if getattr(args, "fixed_query_mode", None):
        return args.fixed_query_mode
    mode = getattr(args, "mode", "run")
    if mode != "run":
        return mode
    sql_parts = list(getattr(args, "sql_parts", []) or [])
    alias = str(sql_parts[0]).lower() if sql_parts else ""
    return alias if alias in {"cost", "explain"} else "run"


def _is_job_diagnosis_stream(args: argparse.Namespace) -> bool:
    return bool(getattr(args, "stream", False) and _command_name(args) == "job.diagnose")
