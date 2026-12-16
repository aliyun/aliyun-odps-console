"""Read caller-visible MaxCompute project events with the current signed identity."""

import json
import re
from collections import Counter
from datetime import datetime, timedelta, timezone
from threading import Lock
from time import monotonic, sleep

from ..exceptions import BackendConnectionError, ValidationError
from .openapi import SignedOpenAPI

TRACKED = frozenset({
    "AddUser", "CreateRole", "GrantRole", "PutRolePolicy", "GrantACL", "GrantLabel", "CreatePackage",
    "UpdateProject", "UpdateProjectIpWhiteList", "DropTable", "DeleteSchema", "ChangeTableData",
    "DownloadTable", "InstanceTunnel", "CreateFunction", "CreateResource",
})
REQUEST_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}")
CURSOR = re.compile(r"[A-Za-z0-9][A-Za-z0-9+/=_:.-]{0,2047}")
_QUERY_LOCK = Lock()
_last_query = 0.0


def _utc_string(value):
    return value.strftime("%Y-%m-%dT%H:%M:%SZ")


def _lookup(source, query):
    global _last_query
    with _QUERY_LOCK:
        remaining = 0.5 - (monotonic() - _last_query)
        if remaining > 0:
            sleep(remaining)
        _last_query = monotonic()
    return source.request("LookupEvents", "/", method="POST", query=query, body=None, write=False,
                          binary=False, request_body_type="formData", decimal_text=False)



def instant(value):
    if not isinstance(value, str) or "T" not in value or not 10 < len(value) <= 40:
        return None
    try:
        value = datetime.fromisoformat(value.removesuffix("Z") + ("+00:00" if value.endswith("Z") else ""))
        return value.astimezone(timezone.utc) if value.utcoffset() is not None else None
    except (ValueError, OverflowError):
        return None


def audit_window(window, *, now=None):
    if not isinstance(window, dict) or window.keys() != {"start", "end"}:
        raise ValidationError("Supply an exact ActionTrail window with start and end.")
    start, end = instant(window["start"]), instant(window["end"])
    now = now or datetime.now(timezone.utc)
    if (start is None or end is None or start.microsecond or end.microsecond or
            not now - timedelta(days=30) <= start < end <= now or end - start > timedelta(days=1)):
        raise ValidationError("Use an offset-qualified ActionTrail window of up to 24 hours within the last 30 days.")
    return start, end


def _event(row, project, region, start, end):
    if isinstance(row, str) and len(row) <= 256 * 1024:
        row = json.loads(row)
    if not isinstance(row, dict):
        raise ValueError("invalid event")
    name = row.get("eventName")
    if row.get("serviceName") != "MaxCompute" or not isinstance(name, str) or name not in TRACKED:
        return None
    event_region, scope = row.get("acsRegion"), row.get("additionalEventData")
    if not isinstance(event_region, str) or not isinstance(scope, dict) or not isinstance(scope.get("ProjectName"), str):
        raise ValueError("missing event scope")
    if event_region != region or scope["ProjectName"] != project:
        return None
    resources = row.get("referencedResources", {})
    if not isinstance(resources, dict) or any(
        key in resources and resources[key] != [project] for key in ("Project", "ACS::MaxCompute::Project")
    ):
        raise ValueError("conflicting event scope")
    at, event_id = instant(row.get("eventTime")), row.get("eventId")
    if at is None or not isinstance(event_id, str) or not REQUEST_ID.fullmatch(event_id):
        raise ValueError("unverified event")
    if not start <= at < end:
        return None
    response = row.get("responseElements")
    response = response if isinstance(response, dict) else {}
    code = response.get("httpCode")
    if row.get("errorCode") or row.get("errorMessage") or response.get("errorCode") or response.get("errorMessage") or response.get("success") is False:
        outcome = "failed"
    elif type(code) is int and 100 <= code < 600:
        outcome = "succeeded" if 200 <= code < 300 else "failed"
    else:
        outcome = "succeeded" if response.get("success") is True else "unknown"
    return event_id, name, outcome


def read_project_events(account, region, project, bounds):
    start, end = bounds
    if not isinstance(region, str) or not re.fullmatch(r"cn-[a-z0-9-]{1,50}", region):
        raise ValidationError("Configure the current China region for ActionTrail reads.")
    source = SignedOpenAPI(account, region, service="actiontrail", endpoint=f"actiontrail.{region}.aliyuncs.com",
                           version="2020-07-06", style="RPC")
    query = {"StartTime": _utc_string(start), "EndTime": _utc_string(end), "MaxResults": 50,
             "LookupAttribute.1.Key": "ResourceName", "LookupAttribute.1.Value": project}
    cursors, conflicting, found = set(), set(), {}
    request_ids, gaps = [], set()
    for _ in range(4):
        page = _lookup(source, query)
        rows, request_id = page.get("Events"), page.get("RequestId", page.get("requestId"))
        if (not isinstance(rows, list) or len(rows) > 50 or not isinstance(request_id, str)
                or not REQUEST_ID.fullmatch(request_id) or instant(page.get("StartTime")) != start
                or instant(page.get("EndTime")) != end):
            raise BackendConnectionError(
                "ActionTrail did not verify the requested event page.",
                context=source.provenance("LookupEvents", request_id, service="ActionTrail"),
            )
        request_ids.append(request_id)
        for row in rows:
            try:
                event = _event(row, project, region, start, end)
            except (ValueError, RecursionError):
                gaps.add("unverified_event")
                continue
            if event is not None:
                identity, name, outcome = event
                if identity in conflicting:
                    continue
                if identity in found and found[identity] != (name, outcome):
                    gaps.add("conflicting_events")
                    del found[identity]
                    conflicting.add(identity)
                else:
                    found[identity] = (name, outcome)
        token = page.get("NextToken")
        if token in (None, ""):
            break
        if not isinstance(token, str) or not CURSOR.fullmatch(token) or token in cursors:
            gaps.add("pagination_unconfirmed")
            break
        cursors.add(token)
        query = {**query, "NextToken": token}
    else:
        gaps.add("page_limit")
    summaries = {}
    for name, outcome in found.values():
        summaries.setdefault(name, Counter())[outcome] += 1
    return {"scope": {"project": project, "region": region, "start": _utc_string(start), "end": _utc_string(end)},
            "source": "ActionTrail.LookupEvents", "requestIds": request_ids, "gaps": sorted(gaps),
            "coverage": "caller_visible_resource_name_filter", "completePages": not gaps,
            "counts": dict(sorted(summaries.items()))}
