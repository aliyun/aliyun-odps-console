"""Parse and render Tunnel transfer CSV values."""

from __future__ import annotations

import re
from datetime import date, datetime
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

from ...contracts.timezones import localize
from ...exceptions import (
    ValidationError,
)


def validate_csv_delimiter(delimiter: str) -> None:
    """Validate the stdlib CSV single-character delimiter contract."""
    if not isinstance(delimiter, str) or len(delimiter) != 1:
        raise ValidationError(
            "`--delimiter` must be exactly one character.",
            suggestion="Use a single character such as `,`, `\\t`, or `|`.",
        )


def csv_supported_type(odps_type: str) -> bool:
    """Return True if a column of this ODPS type can be round-tripped through CSV.

    Primitives are supported; complex types (array/map/struct) are not.
    Type parameters like decimal(10,2), varchar(255) are stripped before checking.
    """
    base = odps_type.strip().lower().split("(", 1)[0].split("<", 1)[0]
    return base in {
        "bigint", "int", "smallint", "tinyint",
        "double", "float", "decimal",
        "boolean",
        "string", "varchar", "char",
        "date", "datetime", "timestamp",
    }


def csv_parse_value(
    text: str, odps_type: str, *, null_marker: str, zone: ZoneInfo | None = None,
) -> Any:
    """Parse a CSV cell into a typed Python value matching an ODPS column type.

    Raises CsvParseError if the text cannot be parsed.
    """
    from decimal import InvalidOperation

    from ...exceptions import CsvParseError

    base = odps_type.strip().lower().split("(", 1)[0].split("<", 1)[0]

    # NULL handling. Explicit marker matches first; for non-string types an
    # empty cell with null_marker="" is also NULL (matches odpscmd default).
    if text == null_marker and not (text == "" and base == "string"):
        return None
    if text == "" and null_marker == "" and base != "string":
        return None

    try:
        if base in {"bigint", "int", "smallint", "tinyint"}:
            return int(text)
        if base in {"double", "float"}:
            return float(text)
        if base == "decimal":
            return Decimal(text)
        if base == "boolean":
            lowered = text.strip().lower()
            if lowered in {"true", "1", "t", "yes"}:
                return True
            if lowered in {"false", "0", "f", "no"}:
                return False
            raise ValueError(f"invalid boolean: {text!r}")
        if base in {"string", "varchar", "char"}:
            return text
        if base == "date":
            return datetime.strptime(text, "%Y-%m-%d").date()
        if base in {"datetime", "timestamp"}:
            if zone is not None:
                if not re.match(r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}", text):
                    raise ValueError("use a date and time including seconds")
                value = datetime.fromisoformat(text.replace("Z", "+00:00"))
                return localize(value, zone) if value.tzinfo is None else value
            normalized = text.replace("T", " ").split(".", 1)[0]
            return datetime.strptime(normalized, "%Y-%m-%d %H:%M:%S")
    except (ValueError, InvalidOperation, ValidationError) as exc:
        raise CsvParseError(
            f"could not parse {text!r} as {odps_type}: {exc}",
        ) from exc

    raise CsvParseError(f"unsupported ODPS type for CSV parse: {odps_type}")


def csv_format_value(value: Any, odps_type: str, *, null_marker: str) -> str:
    """Render a Python value back into a CSV cell string for an ODPS column type."""
    if value is None:
        return null_marker
    base = odps_type.strip().lower().split("(", 1)[0].split("<", 1)[0]

    if base == "boolean":
        return "true" if value else "false"
    if base == "date":
        if isinstance(value, datetime):
            return value.date().isoformat()
        if isinstance(value, date):
            return value.isoformat()
        return str(value)
    if base in {"datetime", "timestamp"}:
        if isinstance(value, datetime):
            return value.strftime("%Y-%m-%d %H:%M:%S")
        return str(value)
    return str(value)
