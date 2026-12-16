"""Translate PyODPS and MaxCompute failures into MaxC errors."""

from __future__ import annotations

import os
import re
from typing import Any

from ...exceptions import (
    BackendConnectionError,
    ColumnNotFoundError,
    FeatureUnavailableError,
    MaxCError,
    NotFoundError,
    PermissionDeniedError,
    ReadOnlyError,
    SchemaNotFoundError,
    SqlError,
    TableNotFoundError,
)

_ODPS_ERROR_TYPES: tuple[Any, Any, Any] | None = None


def _load_odps_error_types() -> tuple[Any, Any, Any]:
    """Load PyODPS exception classes only when translating a backend error."""
    global _ODPS_ERROR_TYPES
    if _ODPS_ERROR_TYPES is None:
        try:
            from odps.errors import NoPermission, NoSuchObject
            from odps.errors import ODPSError as BaseODPSError
        except Exception:  # pragma: no cover - pyodps is optional for local commands
            _ODPS_ERROR_TYPES = ((), (), ())
        else:
            _ODPS_ERROR_TYPES = (NoPermission, NoSuchObject, BaseODPSError)
    return _ODPS_ERROR_TYPES


def __getattr__(name: str) -> Any:
    """Keep historical exception aliases available without eager PyODPS import."""
    aliases = {
        "OdpsNoPermission": 0,
        "OdpsNoSuchObject": 1,
        "ODPSError": 2,
    }
    if name not in aliases:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    error_type = _load_odps_error_types()[aliases[name]]
    return error_type if error_type else Exception


def _append_request_id(suggestion: str | None, exc: Exception) -> str | None:
    request_id = getattr(exc, "request_id", None)
    if not request_id:
        return suggestion
    tag = f"request_id={request_id} (include in bug reports to MaxCompute support)."
    return f"{suggestion} {tag}" if suggestion else tag


def _sanitize_home_paths(text: str) -> str:
    """Replace the user's HOME with ``~`` so error messages don't leak local
    layout into logs, agent output, or shared screenshots. Only the HOME
    prefix is rewritten — unrelated paths (``/etc/...``, ``/tmp/...``) stay
    intact for debugging."""
    home = os.environ.get("HOME") or os.path.expanduser("~")
    if home and home != "~" and home in text:
        return text.replace(home, "~")
    return text


def translate_odps_error(exc: Exception, context: str = "") -> MaxCError:
    """Translate ODPS errors into structured CLI errors."""
    odps_no_permission, odps_no_such_object, odps_error = _load_odps_error_types()
    message = _sanitize_home_paths(str(exc))

    project_name = _extract_resource_name(message, "projects")
    table_name = _extract_resource_name(message, "tables")
    schema_name = _extract_resource_name(message, "schemas")

    if isinstance(exc, ModuleNotFoundError) and exc.name == "pandas":
        return FeatureUnavailableError(
            "pandas is required to read MaxCompute result sets that contain TIMESTAMP-like types.",
            suggestion="Install pandas, or limit sampling / profiling to columns that do not require pandas.",
        )

    if isinstance(exc, odps_no_permission):
        err = _build_permission_error(message, context, project_name, table_name, schema_name)
        err.suggestion = _append_request_id(err.suggestion, exc)
        return err

    if isinstance(exc, odps_no_such_object):
        classification = classify_sql_error(str(exc))
        if classification["error_type"] == "schema_not_found":
            err = SchemaNotFoundError(message, suggestion="Check schema name.")
            err.suggestion = _append_request_id(err.suggestion, exc)
            return err
        if classification["error_type"] == "table_not_found":
            err = TableNotFoundError(message, suggestion="Check table name.")
            err.suggestion = _append_request_id(err.suggestion, exc)
            return err
        if context in {"job", "get_instance", "instance"} or "instance" in message.lower():
            suggestion = "Verify the job ID with `maxc job list`. Job history may have aged out of the server window."
        elif context in {"list_functions", "describe_function"}:
            suggestion = "Verify the registered alias and exact project/schema with `maxc catalog function list --json`."
        else:
            suggestion = "Run `maxc catalog table list` or `maxc catalog table search` to verify the object exists."
        err = NotFoundError(
            message, suggestion=suggestion,
            context={"metadata_kind": "function"} if context in {"list_functions", "describe_function"} else None,
        )
        err.suggestion = _append_request_id(err.suggestion, exc)
        return err

    if isinstance(exc, odps_error):
        lowered = message.lower()
        if "permission" in lowered or "access denied" in lowered or "nopermission" in lowered:
            err = _build_permission_error(message, context, project_name, table_name, schema_name)
            err.suggestion = _append_request_id(err.suggestion, exc)
            return err
        classification = classify_sql_error(message)
        if classification["error_type"] == "schema_not_found":
            err = SchemaNotFoundError(
                message,
                suggestion="Check schema name with `maxc meta list-schemas --json`.",
            )
            err.suggestion = _append_request_id(err.suggestion, exc)
            return err
        if classification["error_type"] == "table_not_found":
            err = TableNotFoundError(
                message,
                suggestion="Run `maxc catalog table search <keyword> --json` or `maxc catalog table list --json` to find the table.",
            )
            err.suggestion = _append_request_id(err.suggestion, exc)
            return err
        if classification["error_type"] == "column_not_found":
            err = ColumnNotFoundError(
                message,
                suggestion="Run `maxc meta describe <table> --json` to inspect available columns.",
            )
            err.suggestion = _append_request_id(err.suggestion, exc)
            return err
        if "readonly mode" in lowered or "read.only" in lowered:
            return ReadOnlyError(
                message,
                suggestion=_append_request_id(
                    (
                        "The MaxCompute backend rejected this statement in server-side "
                        "read-only mode. The client --force flag cannot bypass that "
                        "policy. Use a user-approved change workflow and an environment "
                        "that permits the exact DDL/DML operation."
                    ),
                    exc,
                ),
            )
        if "parse exception" in lowered or "semantic analysis exception" in lowered:
            return SqlError(message, suggestion=_append_request_id(None, exc))
        if "connection" in lowered or "failed to resolve" in lowered:
            return BackendConnectionError(
                message,
                suggestion=_append_request_id(
                    "Check network connectivity, the configured endpoint, and environment variables.",
                    exc,
                ),
            )
        return SqlError(message, suggestion=_append_request_id(None, exc))

    return BackendConnectionError(
        message,
        suggestion="Check MaxCompute network connectivity and environment configuration.",
    )


def _extract_resource_name(message: str, resource_type: str) -> str | None:
    """Extract a resource name from an ODPS error message.

    Stops at ``/`` so a message like ``{acs:odps:*:projects/meta/tables/foo}``
    yields ``meta`` for ``resource_type="projects"`` (not the full path).
    """
    patterns = [
        rf"\{{acs:odps:[^:]*:{resource_type}/([^}}\s/]+)",
        rf"{resource_type}/([^}}\s/]+)",
    ]
    for pattern in patterns:
        match = re.search(pattern, message, re.IGNORECASE)
        if match:
            return match.group(1)
    return None


_SCHEMA_NOT_FOUND_PATTERNS = [
    re.compile(r"(?i)schema\s+'?(\w+)'?\s+does not exist"),
    re.compile(r"(?i)namespace not found:\s*(\w+)"),
    re.compile(r"(?i)no such schema:\s*(\w+)"),
]


_COLUMN_ERROR_PATTERNS = [
    re.compile(r"column\s+(\S+)\s+cannot be resolved", re.IGNORECASE),
    re.compile(r"Invalid column reference\s+['\"]?([^'\"]+?)['\"]?(?:\s|$)", re.IGNORECASE),
    re.compile(r"Unknown column\s+['\"]?([^'\"]+?)['\"]?(?:\s|$)", re.IGNORECASE),
]


_TABLE_ERROR_PATTERNS = [
    re.compile(r"Table not found.*?table\s+(\S+)\s+cannot be resolved", re.IGNORECASE),
    re.compile(r"table\s+(\S+)\s+does not exist", re.IGNORECASE),
    re.compile(r"Table\s+['\"]?([^'\"]+?)['\"]?\s+doesn't exist", re.IGNORECASE),
    re.compile(r"Table not found\s*[:\-]?\s*(\S+)", re.IGNORECASE),
]


def classify_sql_error(message: str) -> dict[str, Any]:
    """Classify an ODPS SQL error message for self-correction context.

    Returns dict with 'error_type' and optionally 'column_name', 'table_name', or 'schema_name'.
    """
    for pattern in _SCHEMA_NOT_FOUND_PATTERNS:
        match = pattern.search(message)
        if match:
            return {"error_type": "schema_not_found", "schema_name": match.group(1)}

    for pattern in _COLUMN_ERROR_PATTERNS:
        match = pattern.search(message)
        if match:
            return {"error_type": "column_not_found", "column_name": match.group(1)}

    for pattern in _TABLE_ERROR_PATTERNS:
        match = pattern.search(message)
        if match:
            return {"error_type": "table_not_found", "table_name": match.group(1)}

    lowered = message.lower()
    if "semantic analysis exception" in lowered or "parse exception" in lowered:
        return {"error_type": "generic_sql_error"}

    return {"error_type": "unknown"}


def _dev_project_hint(project: str | None) -> str:
    """Return a hint about switching to the _dev project if the current project is production."""
    if project and not project.endswith("_dev"):
        return (
            f"Current project '{project}' is a production project. "
            f"Personal accounts usually only have access to the dev project (_dev). "
            f"Try switching: maxc session set --project {project}_dev"
        )
    return ""


def _build_permission_error(
    message: str,
    context: str,
    project_name: str | None,
    table_name: str | None,
    schema_name: str | None,
) -> PermissionDeniedError:
    """Build permission-denied errors with more precise suggestions.

    The original ODPS error (with RequestId, error code, etc.) is always
    preserved as the error message for diagnostics. Context-specific
    guidance goes into the suggestion field.
    """
    dev_hint = _dev_project_hint(project_name)

    if context in {"list_functions", "describe_function"}:
        operation = "project List" if context == "list_functions" else "Function Read"
        return PermissionDeniedError(
            message,
            suggestion=(
                f"Verify {operation} permission in the selected project/schema. "
                "Metadata access and Function Execute are separate; keep the current identity."
            ),
            context={"metadata_kind": "function", "operation": operation},
        )

    if context == "list_projects" and project_name:
        suggestion = f"Verify that your account has `odps:Read` on project {project_name}, or contact the project owner."
        if dev_hint:
            suggestion = f"{dev_hint}\n{suggestion}"
        return PermissionDeniedError(message, suggestion=suggestion)

    if context == "list_schemas":
        target = project_name or "the current project"
        suggestion = f"Verify that your account has `odps:Read` on project {target}."
        if dev_hint:
            suggestion = f"{dev_hint}\n{suggestion}"
        return PermissionDeniedError(message, suggestion=suggestion)

    if context == "get_project_info" and project_name:
        suggestion = f"Verify that your account has `odps:Read` on project {project_name}."
        if dev_hint:
            suggestion = f"{dev_hint}\n{suggestion}"
        return PermissionDeniedError(message, suggestion=suggestion)

    if table_name:
        suggestion = f"Verify that your account has the required permission on table {table_name}, or contact the project owner."
        if dev_hint:
            suggestion = f"{dev_hint}\n{suggestion}"
        return PermissionDeniedError(message, suggestion=suggestion)

    if project_name:
        suggestion = f"Verify that your account has the required permission on project {project_name}, or contact the project owner."
        if dev_hint:
            suggestion = f"{dev_hint}\n{suggestion}"
        return PermissionDeniedError(message, suggestion=suggestion)

    return PermissionDeniedError(message)
