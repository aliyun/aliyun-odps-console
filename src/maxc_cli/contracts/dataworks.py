"""Arguments for one DataWorks read, independent of the CLI parser."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class DataWorksQuery:
    member_id: str | None = None
    tenant: bool = False
    workspace_id: int | None = None
    column_guid: str | None = None
    direction: str | None = None
    env: str | None = None
    name: str | None = None
    biz_date: str | None = None
    status: str | None = None
    task_id: int | None = None
    instance_id: int | None = None
    table: str | None = None
    scan_id: int | None = None
    run_id: int | None = None
    limit: int = 10
    cursor: str | None = None
