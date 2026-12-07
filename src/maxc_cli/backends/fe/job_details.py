"""Summarize MaxCompute tasks and classify job failures."""

from __future__ import annotations

from typing import Any

from ...sql.statements import (
    detect_operation,
    extract_table_names,
)


def build_task_summary(
    sql: str | None,
    *,
    task_names: list[str] | None = None,
    task_types: dict[str, str] | None = None,
) -> dict[str, Any]:
    normalized_sql = (sql or "").strip().rstrip(";")
    return {
        "operation": detect_operation(normalized_sql) if normalized_sql else "UNKNOWN",
        "tables_used": extract_table_names(normalized_sql) if normalized_sql else [],
        "task_names": task_names or [],
        "task_types": task_types or {},
        "sql_excerpt": normalized_sql[:200] if normalized_sql else None,
    }


def classify_failure_reason(reason: str | None) -> dict[str, Any]:
    text = (reason or "").strip()
    if not text:
        return {
            "category": "not_failed",
            "retryable": None,
            "summary": "No diagnosable failure reason is currently available.",
        }
    lowered = text.lower()
    if any(token in lowered for token in ("semantic analysis exception", "parse exception", "syntax")):
        return {
            "category": "sql_semantic_error",
            "retryable": False,
            "summary": "SQL semantic or syntax error.",
        }
    if any(token in lowered for token in ("permission", "access denied", "no privilege")):
        return {
            "category": "permission_error",
            "retryable": False,
            "summary": "Permission was denied or access was rejected.",
        }
    if any(token in lowered for token in ("cancel", "取消")):
        return {
            "category": "client_cancelled",
            "retryable": False,
            "summary": "The job was cancelled explicitly.",
        }
    if any(token in lowered for token in ("quota", "resource", "timeout", "timed out", "memory")):
        return {
            "category": "resource_or_timeout_error",
            "retryable": True,
            "summary": "Resource, quota, or timeout issue; retrying may help.",
        }
    return {
        "category": "unknown_failure",
        "retryable": False,
        "summary": "The failure reason could not be classified.",
    }
