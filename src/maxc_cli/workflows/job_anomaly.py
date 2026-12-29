"""Read partition-ranked anomaly candidates without treating them as live telemetry."""

import json
import math
import re
from hashlib import sha256

from ..contracts.pagination import source_cursor, source_token
from ..exceptions import BackendConnectionError, ValidationError

_TYPES = ("time", "cpu", "memory", "input-bytes")
_ORDER = {"anomaly-score": "anomalyScore", "severity": "severity", "end-time": "endAtTime",
          "duration": "totalSeconds", "cpu": "cpuUsage", "memory": "memUsage", "input-bytes": "inputBytes"}


def _metric(actual, baseline):
    def valid(value):
        return type(value) in (int, float) and 0 <= value < 2**63 - 1
    actual = actual if valid(actual) else None
    baseline = baseline if valid(baseline) else None
    ratio = actual / baseline if actual is not None and baseline else None
    return {"actual": actual, "baselineP95": baseline,
            "ratioToP95": ratio if ratio is not None and math.isfinite(ratio) else None}


def _item(row, types, ended):
    return {
        "jobRef": {"project": row["projectName"], "instanceId": row["instId"]},
        "quotaNickname": row.get("quotaNickname"), "status": row.get("status"),
        "submittedAtTime": row.get("submittedAtTime"), "runningAtTime": row.get("runningAtTime"),
        "endAtTime": ended,
        "anomaly": {"types": types, "rawType": row.get("anomalyType"), "score": row.get("anomalyScore"),
                    "severity": row.get("severity")},
        "baseline": {"sampleCount": row.get("sampleCount")},
        "metrics": {key: _metric(row.get(actual), row.get(p95)) for key, actual, p95 in (
            ("durationSeconds", "totalSeconds", "tsP95"), ("cpuUsage", "cpuUsage", "cpuP95"),
            ("memUsage", "memUsage", "memP95"), ("inputBytes", "inputBytes", "bytesP95"))},
    }


def list_anomalies(api, request, project, quota, start, end, limit, cursor):
    ids = request.get("instanceIds", [])
    types = request.get("types", [])
    status = request.get("status")
    order = request.get("orderBy", "anomaly-score")
    asc = request.get("asc", False)
    if (not isinstance(ids, list) or len(ids) > 100 or
            any(not isinstance(i, str) or not re.fullmatch(r"[^,\s\x00-\x1f]{1,256}", i) for i in ids)
            or len(set(ids)) != len(ids)):
        raise ValidationError("Use up to 100 distinct instance IDs.")
    if (not isinstance(types, list) or any(t not in _TYPES for t in types) or len(set(types)) != len(types)
            or status not in (None, "submitted", "running", "terminated", "failed", "cancelled")
            or not isinstance(order, str) or order not in _ORDER or type(asc) is not bool):
        raise ValidationError("Invalid job anomaly filters or order.")
    query = {"from": start, "to": end, "maxResults": limit, "orderColumn": _ORDER[order], "ascOrder": asc}
    for key, value in (("projectList", project), ("quotaNicknameList", quota),
                       ("instanceIdList", ",".join(ids)), ("statusList", status)):
        if value:
            query[key] = value
    # Bound cursor size even for a long list of instance IDs.
    params = json.dumps([api.region, query, types], sort_keys=True).encode()
    binding = ["job.anomaly.list", sha256(params).hexdigest()]
    token = source_token(cursor, binding)
    if token:
        query["nextToken"] = token
    result, origin = api.maxcompute("ListAnomalyJobInfos", "/api/v1/jobs/anomaly", query=query)
    rows, total, more = (result.get(k) for k in ("anomalyJobInfoList", "totalCount", "nextToken"))
    if (not isinstance(rows, list) or len(rows) > limit or type(total) is not int or total < len(rows)
            or (not cursor and total > len(rows) and not more)
            or (more is not None and (not isinstance(more, str) or len(more) > 4096 or not more.strip() or more == token))):
        raise BackendConnectionError("Invalid anomaly page or continuation.", context=origin)

    items = []
    unverified = []
    outside = unknown_type = 0
    for row in rows:
        if (not isinstance(row, dict) or row.get("region") != api.region
                or not isinstance(row.get("projectName"), str) or not row["projectName"].strip()
                or not isinstance(row.get("instId"), str) or not row["instId"].strip()
                or project and row["projectName"] != project or ids and row["instId"] not in ids
                or quota and row.get("quotaNickname") != quota or status and row.get("status") != status):
            raise BackendConnectionError("Anomaly row outside the requested scope.", context=origin)
        # POP selects hour partitions, which can include rows outside the requested interval.
        ended = row.get("endAtTime")
        if type(ended) is not int or ended <= 0:
            ended = None
        if ended is not None and not start <= ended < end:
            outside += 1
            continue
        # The API's name conversion can read a four-bit string as decimal; its filter tests equality.
        bits = row.get("anomalyType")
        decoded = None
        if isinstance(bits, str) and re.fullmatch("[01]{4}", bits):
            decoded = [name for bit, name in zip(bits, _TYPES) if bit == "1"]
        else:
            unknown_type += 1
        if types and not set(types).intersection(decoded or []):
            continue
        # Historical running snapshots are not evidence of either completion or current state.
        target = items if ended is not None else unverified
        target.append(_item(row, decoded, ended))
    return {
        "scope": {"region": api.region, **{k: request[k] for k in ("project", "quota", "scope") if k in request}},
        "window": {"start": start, "end": end, "basis": "endAtTime", "unit": "seconds"},
        "sourceTotalCount": total, "items": items, "unverifiedItems": unverified,
        "coverage": {"sourcePageRows": len(rows), "outsideWindow": outside, "unknownEndTime": len(unverified),
                     "unknownType": unknown_type, "snapshotStable": False, "freshnessVerified": False,
                     "detectionCoverageVerified": False},
        "nextCursor": source_cursor(more, binding) if more else None, "provenance": origin,
    }
