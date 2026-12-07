"""Resolve sample requests and summarize returned rows."""

from __future__ import annotations

from collections import Counter
from decimal import Decimal
from typing import Any

from ...config import TableDefinition
from ...contracts.partitions import (
    canonical_partition_spec,
    normalize_partition_values,
    parse_partition_spec,
)
from ...exceptions import (
    ValidationError,
)


def resolve_sample_request(
    table: TableDefinition,
    *,
    partition: str | None,
    columns: list[str] | None,
    strict_partition_check: bool,
) -> tuple[list[str], str | None, dict[str, str]]:
    column_lookup = {
        column.name: column
        for column in [*table.columns, *table.partition_columns]
    }
    selected_columns = columns or [column.name for column in table.columns]
    missing_columns = [column for column in selected_columns if column not in column_lookup]
    if missing_columns:
        raise ValidationError(
            f"Unknown column(s): {', '.join(missing_columns)}",
            suggestion="Run `maxc meta describe` to inspect the available schema.",
        )

    applied_partition = None
    partition_values: dict[str, str] = {}
    if partition:
        partition_column_names = [column.name for column in table.partition_columns]
        if not partition_column_names:
            raise ValidationError(
                f"Table `{table.name}` is not partitioned, so `--partition` cannot be used.",
                suggestion="Run `maxc meta describe` or `maxc meta latest-partition` first.",
            )
        partition_values = normalize_partition_values(
            parse_partition_spec(partition),
            partition_column_names,
        )
        if not partition_values:
            raise ValidationError(
                "`--partition` could not be parsed.",
                suggestion="Example: `--partition ds=2026-03-20`",
            )
        if set(partition_values) != set(partition_column_names):
            raise ValidationError(
                f"`--partition` must provide all partition columns: {', '.join(partition_column_names)}.",
                suggestion=f"Example: `--partition {canonical_partition_spec(dict.fromkeys(partition_column_names, '...'))}`",
            )
        applied_partition = canonical_partition_spec(
            {name: partition_values[name] for name in partition_column_names}
        )

        if strict_partition_check and table.partitions:
            normalized_partitions = {
                canonical_partition_spec(normalize_partition_values(parse_partition_spec(item), partition_column_names))
                for item in table.partitions
            }
            if applied_partition not in normalized_partitions:
                raise ValidationError(
                    f"Partition does not exist: {applied_partition}",
                    suggestion="Run `maxc meta latest-partition` or `maxc meta partitions` first.",
                )

    deduped_columns: list[str] = []
    for column in selected_columns:
        if column not in deduped_columns:
            deduped_columns.append(column)
    return deduped_columns, applied_partition, partition_values


def build_sample_schema(table: TableDefinition, selected_columns: list[str]) -> list[dict[str, Any]]:
    column_lookup = {
        column.name: column
        for column in [*table.columns, *table.partition_columns]
    }
    return [
        {
            "name": column_lookup[name].name,
            "type": column_lookup[name].type,
            "comment": column_lookup[name].comment,
        }
        for name in selected_columns
    ]


def project_sample_rows(
    rows: list[dict[str, Any]],
    selected_columns: list[str],
    partition_values: dict[str, str],
) -> list[dict[str, Any]]:
    projected_rows: list[dict[str, Any]] = []
    for row in rows:
        projected: dict[str, Any] = {}
        for column in selected_columns:
            if column in row:
                projected[column] = row[column]
            else:
                projected[column] = partition_values.get(column)
        projected_rows.append(projected)
    return projected_rows


def top_values(values: list[Any], limit: int = 5) -> list[dict[str, Any]]:
    counter = Counter(str(value) for value in values)
    return [
        {"value": value, "count": count}
        for value, count in counter.most_common(limit)
    ]


def build_profile(
    table: TableDefinition,
    sample_rows: list[dict[str, Any]],
    *,
    applied_partition: str | None = None,
) -> dict[str, Any]:
    profiles = []
    for column in table.columns:
        values = [row.get(column.name) for row in sample_rows]
        non_null = [value for value in values if value is not None]
        profile: dict[str, Any] = {
            "name": column.name,
            "type": column.type,
            "comment": column.comment,
            "null_count_in_sample": len(values) - len(non_null),
            "null_ratio_in_sample": round((len(values) - len(non_null)) / len(values), 4) if values else None,
            "sample_size": len(values),
            "sample_values": non_null[:3],
            "distinct_count_in_sample": len({str(item) for item in non_null}),
            "top_values_in_sample": top_values(non_null),
        }
        if non_null and all(isinstance(item, (int, float, Decimal)) for item in non_null):
            numeric = [float(item) for item in non_null]
            profile["min"] = min(numeric)
            profile["max"] = max(numeric)
        profiles.append(profile)
    return {
        "table_name": table.name,
        "partition_count": len(table.partitions),
        "applied_partition": applied_partition,
        "sampled_rows": len(sample_rows),
        "columns": profiles,
    }
