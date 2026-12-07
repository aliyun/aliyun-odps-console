"""Parse partition specifications and compute partition freshness."""

from __future__ import annotations

import re
from datetime import date, datetime, timezone
from typing import Any

from ..config import TableDefinition
from .values import normalize_time_value, now_utc_iso, parse_time_value

PARTITION_PATH_RE = re.compile(r"/(?=[A-Za-z_][\w]*\s*=)")


FRESHNESS_FRESH_HOURS = 36


FRESHNESS_STALE_HOURS = 72


def build_latest_partition_info(
    table: TableDefinition,
    *,
    source: str,
    partitions: list[str] | None = None,
    latest_partition_override: str | None = None,
    visible_partition_count: int | None = None,
) -> tuple[dict[str, Any], list[str]]:
    warnings: list[str] = []
    partition_columns = [column.name for column in table.partition_columns]
    has_partitions = bool(partition_columns)
    candidates = list(partitions) if partitions is not None else list(table.partitions)
    latest_partition = latest_partition_override or select_latest_partition(
        candidates,
        partition_columns,
    )

    if not has_partitions:
        warnings.append("The table is not partitioned, so `latest_partition` is `null`.")
    elif not latest_partition:
        warnings.append("No visible partitions were returned, so `latest_partition` is `null`.")

    partition_values = normalize_partition_values(
        parse_partition_spec(latest_partition) if latest_partition else {},
        partition_columns,
    )
    if latest_partition and not partition_values:
        warnings.append("A latest partition was returned, but its partition spec could not be parsed reliably.")

    if visible_partition_count is None and (partitions is not None or latest_partition_override is None):
        visible_partition_count = len(candidates)

    payload = {
        "table_name": table.name,
        "has_partitions": has_partitions,
        "partition_columns": partition_columns,
        "latest_partition": latest_partition,
        "latest_partition_values": partition_values,
        "reference_time": partition_reference_time(partition_values, partition_columns),
        "latest_partition_source": source,
        "visible_partition_count": visible_partition_count,
        "observed_at": now_utc_iso(),
    }
    return payload, warnings


def build_freshness_info(
    table: TableDefinition,
    latest_partition_payload: dict[str, Any],
    *,
    warnings: list[str] | None = None,
) -> tuple[dict[str, Any], list[str]]:
    payload_warnings = list(warnings or [])
    observed_at = now_utc_iso()
    observed_dt = parse_time_value(observed_at)
    partition_time = latest_partition_payload.get("reference_time")
    latest_partition = latest_partition_payload.get("latest_partition")
    freshness_source = "latest_partition"
    reference_time = partition_time

    if reference_time is None and table.updated_at:
        freshness_source = "table_updated_at"
        reference_time = normalize_time_value(table.updated_at)
        if latest_partition_payload.get("has_partitions"):
            payload_warnings.append("The latest partition could not be converted to a timestamp, so freshness fell back to `updated_at`.")
        else:
            payload_warnings.append("The table is not partitioned, so freshness was inferred from `updated_at`.")
    elif reference_time is None:
        freshness_source = "unknown"
        if latest_partition:
            payload_warnings.append("A latest partition exists, but its values do not form a parseable timestamp.")
        else:
            payload_warnings.append("No parseable partition timestamp or `updated_at` value was available, so freshness is `unknown`.")

    age_seconds: int | None = None
    age_hours: float | None = None
    age_days: float | None = None
    freshness_status = "unknown"
    reference_dt = parse_time_value(reference_time) if reference_time else None

    if observed_dt and reference_dt:
        delta_seconds = int((observed_dt - reference_dt).total_seconds())
        if delta_seconds < 0:
            payload_warnings.append("The reference time is in the future, so freshness age was clamped to 0 seconds.")
            delta_seconds = 0
        age_seconds = delta_seconds
        age_hours = round(delta_seconds / 3600, 2)
        age_days = round(delta_seconds / 86400, 2)
        if age_hours <= FRESHNESS_FRESH_HOURS:
            freshness_status = "fresh"
        elif age_hours <= FRESHNESS_STALE_HOURS:
            freshness_status = "lagging"
        else:
            freshness_status = "stale"

    payload = {
        "table_name": table.name,
        "freshness_source": freshness_source,
        "freshness_status": freshness_status,
        "reference_time": reference_time,
        "observed_at": observed_at,
        "age_seconds": age_seconds,
        "age_hours": age_hours,
        "age_days": age_days,
        "latest_partition": latest_partition,
        "latest_partition_values": latest_partition_payload.get("latest_partition_values", {}),
        "partition_columns": latest_partition_payload.get("partition_columns", []),
        "latest_partition_source": latest_partition_payload.get("latest_partition_source"),
        "visible_partition_count": latest_partition_payload.get("visible_partition_count"),
        "status_thresholds": {
            "fresh_hours": FRESHNESS_FRESH_HOURS,
            "stale_hours": FRESHNESS_STALE_HOURS,
        },
    }
    return payload, payload_warnings


def select_latest_partition(partitions: list[str], partition_columns: list[str]) -> str | None:
    if not partitions:
        return None
    return max(
        partitions,
        key=lambda item: partition_sort_key(item, partition_columns),
    )


def partition_sort_key(spec: str, partition_columns: list[str]) -> tuple[Any, ...]:
    values = normalize_partition_values(parse_partition_spec(spec), partition_columns)
    ordered_keys = partition_columns or list(values)
    if not ordered_keys:
        return (spec,)
    return tuple(sortable_partition_value(values.get(key)) for key in ordered_keys)


def parse_partition_spec(spec: str | None) -> dict[str, str]:
    if not spec:
        return {}
    normalized = PARTITION_PATH_RE.sub(",", spec.strip())
    values: dict[str, str] = {}
    for item in normalized.split(","):
        segment = item.strip()
        if not segment or "=" not in segment:
            continue
        key, value = segment.split("=", 1)
        values[key.strip()] = value.strip().strip("'").strip('"')
    return values


def normalize_partition_values(
    values: dict[str, str],
    partition_columns: list[str],
) -> dict[str, str]:
    ordered: dict[str, str] = {}
    for key in partition_columns:
        if key in values:
            ordered[key] = values[key]
    for key, value in values.items():
        if key not in ordered:
            ordered[key] = value
    return ordered


def partition_reference_time(
    partition_values: dict[str, str],
    partition_columns: list[str],
) -> str | None:
    if not partition_values:
        return None

    ordered_keys = partition_columns or list(partition_values)
    base_key = next((key for key in ordered_keys if key in partition_values), None)
    if base_key is not None:
        base_date = parse_date_value(partition_values.get(base_key))
        if base_date is not None:
            hour = parse_partition_component(partition_values, {"hh", "hour", "hr"})
            minute = parse_partition_component(partition_values, {"mi", "minute", "mm"})
            second = parse_partition_component(partition_values, {"ss", "second"})
            if hour is not None or minute is not None or second is not None:
                return datetime(
                    base_date.year,
                    base_date.month,
                    base_date.day,
                    hour or 0,
                    minute or 0,
                    second or 0,
                    tzinfo=timezone.utc,
                ).isoformat()

    for key in reversed(ordered_keys):
        candidate = normalize_time_value(partition_values.get(key))
        if candidate is not None:
            return candidate
    for value in partition_values.values():
        candidate = normalize_time_value(value)
        if candidate is not None:
            return candidate
    return None


def parse_partition_component(values: dict[str, str], names: set[str]) -> int | None:
    for key, value in values.items():
        if key.lower() not in names:
            continue
        text = str(value).strip()
        if not re.fullmatch(r"\d{1,2}", text):
            continue
        return int(text)
    return None


def sortable_partition_value(value: Any) -> tuple[int, Any]:
    if value is None:
        return (0, "")
    text = str(value).strip().strip("'").strip('"')
    if re.fullmatch(r"-?\d+", text):
        return (1, int(text))
    if re.fullmatch(r"-?\d+\.\d+", text):
        return (2, float(text))
    normalized_time = normalize_time_value(text)
    if normalized_time is not None:
        dt = parse_time_value(normalized_time)
        if dt is not None:
            return (3, int(dt.timestamp()))
    return (4, text.lower())


def parse_date_value(value: Any) -> date | None:
    text = str(value).strip().strip("'").strip('"')
    for fmt in ("%Y-%m-%d", "%Y%m%d"):
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    return None


def partition_spec_text(partition: Any) -> str | None:
    if partition is None:
        return None
    spec = getattr(partition, "partition_spec", None)
    target = spec if spec is not None else partition
    text = str(target).strip()
    return text or None


def canonical_partition_spec(values: dict[str, str]) -> str:
    return ",".join(f"{key}={value}" for key, value in values.items())
