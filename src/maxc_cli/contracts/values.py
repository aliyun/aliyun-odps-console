"""Convert result values and timestamps to stable wire types."""

from __future__ import annotations

import json
import re
from collections.abc import Iterable
from datetime import date, datetime, time, timezone
from decimal import Decimal
from typing import Any


def now_utc_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def short_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True)


ISO_TIMEZONE_COLON_RE = re.compile(r"([+-]\d{2}):(\d{2})$")


def normalize_time_value(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip().strip("'").strip('"')
    if not text:
        return None
    parsed = parse_time_value(text)
    return parsed.isoformat() if parsed is not None else None


def parse_time_value(value: Any) -> datetime | None:
    if value is None:
        return None
    text = str(value).strip().strip("'").strip('"')
    if not text:
        return None

    candidate = text.replace("Z", "+00:00")
    fromisoformat = getattr(datetime, "fromisoformat", None)
    parsed = None
    if fromisoformat is not None:
        try:
            parsed = fromisoformat(candidate)
        except ValueError:
            parsed = None
    if parsed is not None:
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed

    normalized_candidate = ISO_TIMEZONE_COLON_RE.sub(r"\1\2", candidate)
    for fmt in (
        "%Y-%m-%dT%H:%M:%S.%f%z",
        "%Y-%m-%dT%H:%M:%S%z",
        "%Y-%m-%d %H:%M:%S.%f%z",
        "%Y-%m-%d %H:%M:%S%z",
        "%Y-%m-%dT%H:%M:%S.%f",
        "%Y-%m-%dT%H:%M:%S",
        "%Y%m%d%H%M%S",
        "%Y%m%d%H",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%d",
        "%Y%m%d",
    ):
        try:
            source = normalized_candidate if "%z" in fmt else text
            parsed = datetime.strptime(source, fmt)
        except ValueError:
            continue
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed
    return None


def record_to_dict(columns: list[str], values: Iterable[Any]) -> dict[str, Any]:
    return {
        column: json_safe(value)
        for column, value in zip(columns, values)
    }


def _attach_local_tz_iso(value: datetime) -> str:
    """ISO-format a datetime, attaching local tz when naive.

    Stdlib ``datetime.astimezone()`` (no arg) interprets a naive datetime as
    local wall-clock and attaches the local tzinfo. Pandas 3.x removed that
    overload on ``pandas.Timestamp`` (a ``datetime`` subclass) — it now raises
    ``TypeError: tz_convert() takes exactly 2 positional arguments``. Fall back
    to plain ``isoformat()`` for those values; the server-side wall-clock isn't
    reliably "local" anyway, so a naive ISO string is the honest output.
    """
    if value.tzinfo is not None:
        return value.isoformat()
    try:
        return value.astimezone().isoformat()
    except TypeError:
        return value.isoformat()


def json_safe(value: Any) -> Any:
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, datetime):
        return _attach_local_tz_iso(value)
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, time):
        return value.isoformat()
    if isinstance(value, bytes):
        try:
            return value.decode("utf-8")
        except Exception:
            return value.hex()
    return value


def _dt_to_iso(value: datetime | None) -> str | None:
    if value is None:
        return None
    return _attach_local_tz_iso(value)


def _duration_ms(start: datetime | None, end: datetime | None) -> int:
    if start is None or end is None:
        return 0
    return int((end - start).total_seconds() * 1000)
