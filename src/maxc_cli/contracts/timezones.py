"""Resolve the CLI timezone and interpret local timestamps safely."""

from __future__ import annotations

import os
from datetime import datetime
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from ..exceptions import ValidationError


def timezone_from_name(name: object, *, field: str) -> ZoneInfo:
    if isinstance(name, str) and name:
        try:
            return ZoneInfo(name)
        except (ValueError, ZoneInfoNotFoundError):
            pass
    raise ValidationError(f"{field} must be a valid IANA time zone, such as Asia/Shanghai.")


def configured_timezone() -> ZoneInfo | None:
    name = os.environ.get("TIMEZONE")
    return timezone_from_name(name, field="TIMEZONE") if name else None


def localize(value: datetime, zone: ZoneInfo) -> datetime:
    """Reject local times that disappear or repeat at an offset transition."""
    first = value.replace(tzinfo=zone, fold=0)
    second = value.replace(tzinfo=zone, fold=1)
    if first.utcoffset() != second.utcoffset():
        raise ValidationError("Local time is ambiguous or nonexistent. Supply an explicit UTC offset.")
    return first
