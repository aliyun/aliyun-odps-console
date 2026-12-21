"""Merge sorted storage pages across the caller's current schema inventory."""

import json
import math
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from heapq import nlargest

from ..contracts.pagination import source_cursor, source_token
from ..exceptions import (
    BackendConnectionError,
    FeatureUnavailableError,
    MaxCError,
    TwoTierNamespaceError,
    ValidationError,
)

_UNIT_BYTES = {unit: 1024 ** index for index, unit in enumerate(("B", "KB", "MB", "GB", "TB"))}


def _offsets(cursor, binding, count):
    # Only schemas that contributed a row advance. Keep their indexes rather
    # than copying every schema name into each continuation.
    token = source_token(cursor, binding)
    if token is None:
        return {}
    try:
        offsets = {}
        for entry in token.split(","):
            index, offset = map(int, entry.split(":"))
            if not 0 <= index < count or not 0 < offset <= 10_000_000 or index in offsets:
                raise ValueError
            offsets[index] = offset
        return offsets
    except ValueError as exc:
        raise ValidationError("Use the previous project storage cursor.") from exc


def _size(row, project, schema):
    if (not isinstance(row, dict) or row.get("projectName") != project or row.get("schemaName") != schema
            or not isinstance(row.get("tableName"), str) or not row["tableName"]):
        raise BackendConnectionError("The storage source returned an unverified table identity.")
    value, unit = row.get("totalStorage"), row.get("totalStorageUnit")
    if (type(value) not in (int, float) or value < 0 or not isinstance(unit, str)
            or unit not in _UNIT_BYTES or not math.isfinite(value * _UNIT_BYTES[unit])):
        raise BackendConnectionError("The storage source returned an invalid size or unit.")
    return value * _UNIT_BYTES[unit]


def _window(api, project, schema, date, limit, offset):
    # At most two source pages cover the next 'limit' candidates. Include
    # the last consumed page at exact boundaries to verify exhaustion: this
    # source reports zero total for an empty out-of-range page.
    start = max(0, offset - 1) // limit * limit
    rows, origins = [], []
    total = None
    while start < offset + limit and (total is None or start < total):
        number = start // limit + 1
        query = {"date": date, "schema": schema, "recentDays": 1, "orderColumn": "totalStorage",
                 "ascOrder": False, "pageSize": limit, "pageNumber": number}
        data, origin = api.maxcompute(
            "ListStorageTablesInfo", f"/api/v1/observations/analysis/storage/projects/{project}/tablesInfo", query=query,
        )
        page = data.get("storageTableInfoList")
        count = data.get("totalCount")
        if (data.get("date") != date or type(count) is not int or count < offset
                or (total is not None and count != total) or data.get("pageSize") != limit
                or (count and data.get("pageNumber") != number)
                or not isinstance(page, list) or len(page) != min(limit, count - start)):
            raise BackendConnectionError("Could not verify the storage source date, page or count.", context=origin)
        total = count
        origins.append({"schema": schema, **origin})
        rows.extend((_size(row, project, schema), row) for row in page)
        start += limit
    if (len({row["tableName"] for _, row in rows}) != len(rows)
            or any(a[0] < b[0] for a, b in zip(rows, rows[1:]))):
        raise BackendConnectionError("The storage source returned repeated tables or inconsistent ordering.")
    skip = offset - max(0, offset - 1) // limit * limit
    return rows[skip:skip + limit], total, origins


def _object(row):
    return {
        "ref": {"kind": "table", "project": row["projectName"], "schema": row["schemaName"], "name": row["tableName"]},
        "size": {"value": row["totalStorage"], "unit": row["totalStorageUnit"]},
        **{key: row[key] for key in ("storageType", "isPartitioned", "totalStorageFileCount", "lastAccessTime",
                                     "totalFrequency", "rate", "totalInputAmount", "totalInputAmountUnit") if key in row},
    }


def rank_project_storage(backend, api, project, date, limit, cursor):
    try:
        inventory = backend.list_schemas(project=project)
    except TwoTierNamespaceError:
        inventory = [{"name": "default"}]
    if not inventory or any(not isinstance(row, dict) or not isinstance(row.get("name"), str)
                            or not row["name"].strip() for row in inventory):
        raise FeatureUnavailableError("Could not establish the caller-visible project schemas.")
    schemas = sorted({row["name"] for row in inventory})
    digest = sha256(json.dumps(schemas).encode()).hexdigest()
    binding = ["storage_usage_query", api.region, project, date, limit, digest]
    offsets = _offsets(cursor, binding, len(schemas))
    candidates, origins, failed = [], [], []
    total = 0
    with ThreadPoolExecutor(max_workers=min(4, len(schemas))) as executor:
        pages = [executor.submit(_window, api, project, schema, date, limit, offsets.get(i, 0))
                 for i, schema in enumerate(schemas)]
        for index, future in enumerate(pages):
            try:
                rows, count, sources = future.result()
            except MaxCError as exc:
                failed.append({"schema": schemas[index], "code": exc.error_code, "message": exc.message,
                               "retriable": exc.recoverable})
                continue
            total += count
            origins.extend(sources)
            candidates.extend((size, index, row) for size, row in rows)

    selected = nlargest(limit, candidates, key=lambda item: item[0])
    for _, index, _ in selected:
        offsets[index] = offsets.get(index, 0) + 1
    cursor = None
    if not failed and sum(offsets.values()) < total:
        token = ",".join(f"{index}:{offset}" for index, offset in offsets.items())
        if len(token) > 4096:
            raise FeatureUnavailableError("The project continuation exceeds the cursor limit. Read individual schemas.")
        cursor = source_cursor(token, binding)
    return {
        "scope": {"kind": "project", "name": project}, "date": date,
        "objectsOrSeries": [_object(row) for _, _, row in selected], "nextCursor": cursor,
        "coverage": {"complete": not failed, "schemaScope": "caller_visible", "schemaCount": len(schemas),
                     "sourceTotal": None if failed else total, "failedSchemas": failed},
        "provenance": origins,
    }
