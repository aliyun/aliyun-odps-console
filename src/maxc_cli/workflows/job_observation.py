"""Scoped reads of public job, capacity and project observations."""

import math
import time

from ..exceptions import BackendConnectionError, ValidationError

PROJECT_SECTIONS = {
    "basic": ("name", "comment", "owner", "regionId", "status", "defaultQuota", "createdTime", "type"),
    "properties": ("properties",),
    "security": ("securityProperties",),
    "ip-whitelist": ("ipWhiteList",),
    "administrators": ("superAdmins",),
}
_USAGE = ("jobUsage", "jobWaiting", "quotaUsage", "quotaWaiting", "quotaLimit")


def _subset(record, keys):
    return {key: record[key] for key in keys if key in record}


def project_snapshot(api, request):
    from .operations import fields, short_name

    fields(request, ("project", "sections"))
    project = short_name(request.get("project"))
    sections = request.get("sections", list(PROJECT_SECTIONS))
    if (not isinstance(sections, list) or not sections
            or any(not isinstance(key, str) or key not in PROJECT_SECTIONS for key in sections)
            or len(set(sections)) != len(sections)):
        raise ValidationError("Select distinct project sections.")
    data, origin = api.maxcompute("GetProject", f"/api/v1/projects/{project}", query={"verbose": "true"})
    if data.get("name") != project or (api.region and data.get("regionId", api.region) != api.region):
        raise BackendConnectionError("The source returned a different project or region.", context=origin)
    result = {key: _subset(data, PROJECT_SECTIONS[key]) for key in sections}
    return {"project": project, "sections": result, "provenance": origin,
            "missingSections": [key for key in sections if not any(v is not None for v in result[key].values())]}


def _number(value):
    return type(value) in (int, float) and 0 <= value <= 1e100


def _peak(points):
    return max(points, key=lambda pair: pair[1], default=None)


def quota_usage(api, request):
    from .operations import fields, path_id, short_name

    fields(request, ("project", "instanceId", "summary"))
    if type(request.get("summary", False)) is not bool:
        raise ValidationError("Summary must be a boolean.")
    target = {"project": short_name(request.get("project")), "instanceId": path_id(request.get("instanceId"))}
    data, origin = api.maxcompute("GetJobAnalyzeQuotaUsage", "/api/v1/jobs/analyze/quota/usage", query=target)
    times = data.get("timestamps")
    if (any(data.get(k, v) != v for k, v in target.items())
            or not isinstance(times, list)
            or any(type(t) is not int or not 0 < t < 10**10 for t in times)
            or any(left >= right for left, right in zip(times, times[1:]))):
        raise BackendConnectionError("Job identity or sample timestamps are invalid.", context=origin)
    series = _subset(data, _USAGE)
    for values in series.values():
        if (not isinstance(values, list) or len(values) != len(times)
                or any(v is not None and not _number(v) for v in values)):
            raise BackendConnectionError("The job and Quota series are not aligned.", context=origin)
    observed = {key: sum(v is not None for v in values) for key, values in series.items()}
    result = {"target": target, "timestampUnit": "unix_seconds", "unit": "CU", "provenance": origin,
              "coverage": {"samples": len(times), "observed": observed,
                           "missingSeries": [key for key in _USAGE if key not in series]}}
    if not request.get("summary"):
        return {**result, "timestamps": times, **series}

    def points(key):
        return [(t, v) for t, v in zip(times, series.get(key, [])) if v is not None]

    waiting = dict(points("jobWaiting"))
    limits = dict(points("quotaLimit"))
    ratios = [(t, used / limits[t]) for t, used in points("quotaUsage") if limits.get(t)]
    paired = [(t, usage) for t, usage in ratios if t in waiting]
    result["summary"] = {
        "peakJobUsage": _peak(points("jobUsage")), "peakJobWaiting": _peak(points("jobWaiting")),
        "peakQuotaUtilization": _peak(ratios), "utilizationSamples": len(ratios),
        "waitingSampleRatio": sum(v > 0 for v in waiting.values()) / len(waiting) if waiting else None,
        "pairedSamples": len(paired), "highUtilizationThreshold": 0.9,
        "waitingAndHighUtilizationSamples": sum(waiting[t] > 0 and usage >= 0.9 for t, usage in paired)
        if paired else None,
    }
    return result


def distribution(api, request):
    from .operations import fields, parse_window_timestamp, path_id, quota_ref, short_name

    fields(request, ("quota", "at", "project", "instanceId"))
    fields(request.get("quota"), ("name", "kind"))
    query = {"quotaNickname": quota_ref(request["quota"])["name"]}
    if "project" in request or "instanceId" in request:
        query.update(project=short_name(request.get("project")), instanceId=path_id(request.get("instanceId")))
    try:
        stamp = parse_window_timestamp(request["at"])
        if stamp.tzinfo is None or stamp.microsecond:
            raise ValueError
        requested = int(stamp.timestamp())
    except (TypeError, ValueError, AttributeError, KeyError, OverflowError, OSError) as exc:
        raise ValidationError("Use an ISO 8601 time with seconds and a UTC offset.") from exc
    now = time.time()
    if not now - 45 * 86400 < requested <= now:
        raise ValidationError("Select a past time within the last 45 days.")
    data, origin = api.maxcompute("GetJobAnalyzeQuotaDistribution", "/api/v1/jobs/analyze/quota/distribution",
                                 query={**query, "timestamp": requested})
    actual = data.get("currentTime")
    minute = requested - requested % 60
    if (type(actual) is not int or actual not in (0, minute, minute + 60)
            or data.get("quotaNickname", query["quotaNickname"]) != query["quotaNickname"]):
        raise BackendConnectionError("Unexpected quota or sample time.", context=origin)
    result = {"target": query, "requestedTime": requested, "currentTime": actual or None,
              "timestampUnit": "unix_seconds", "provenance": origin}
    for state in ("running", "waiting"):
        group = data.get(state)
        if group is None:
            continue
        if not actual or not isinstance(group, dict):
            raise BackendConnectionError("Invalid distribution sample.", context=origin)
        summary = _subset(group, ("totalCu", "totalJobCount"))
        if "distribution" in group:
            rows = group["distribution"]
            if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
                raise BackendConnectionError("Invalid priority distribution.", context=origin)
            summary["distribution"] = [_subset(row, ("priority", "jobCount", "cu", "percent")) for row in rows]
        current = group.get("currentJob")
        if current is not None:
            if (not isinstance(current, dict) or "instanceId" not in query
                    or current.get("instanceId") != query["instanceId"]):
                raise BackendConnectionError("Unexpected instance in distribution.", context=origin)
            summary["currentJob"] = _subset(current, ("instanceId", "priority", "cu", "percent"))
        result[state] = summary
    return result


_JOB_UNITS = {"runningTime": "seconds", "waitingTime": "seconds", "totalTime": "seconds",
              "inputBytes": "bytes", "cuUsage": "CU-hours", "memoryUsage": "memory-hours"}


def compare(api, request, read_job):
    from .operations import fields, path_id, short_name

    fields(request, ("project", "instanceId", "reference"))
    project = short_name(request.get("project"))
    ids = [path_id(request.get(key)) for key in ("instanceId", "reference")]
    if ids[0] == ids[1]:
        raise ValidationError("Select two distinct instances in the same project.")
    jobs, origins = [], []
    for instance in ids:
        row, origin = read_job(api, {"project": project, "instanceId": instance})
        job = _subset(row, ("instanceId", "status", "jobType", "signature", "quotaNickname", "priority"))
        for key in ("submittedAtTime", "runningAtTime", "endAtTime"):
            stamp = row.get(key)
            job[key] = stamp if type(stamp) is int and 0 < stamp < 9999999999 else None
        for key in _JOB_UNITS:
            job[key] = row[key] if _number(row.get(key)) else None
        # The service can substitute submission time for first resource assignment.
        # Preserve the reported duration only. It cannot establish queueing cause.
        if not job["endAtTime"]:
            job["cuUsage"] = job["memoryUsage"] = None
        jobs.append(job)
        origins.append(origin)
    current, reference = jobs
    changes = {}
    for key in _JOB_UNITS:
        a, b = current[key], reference[key]
        changes[key] = {"delta": a - b if a is not None and b is not None else None,
                        "ratio": a / b if a is not None and b else None}
    return {"project": project, "instance": current, "reference": reference, "changes": changes,
            "units": {"timestamps": "unix_seconds", **_JOB_UNITS},
            "sameSignature": current["signature"] == reference["signature"]
            if current.get("signature") and reference.get("signature") else None,
            "provenance": origins}


def metric_options(request):
    strategy = request.get("aggregation", "max")
    minute = request.get("grain") == "minute"
    interval = request.get("interval", 60 if minute else None)
    if strategy not in ("avg", "max"):
        raise ValidationError("Select max or avg bucket aggregation.")
    if ("interval" in request and (type(interval) is not int or interval not in (60, 300, 900))
            or minute and interval != 60):
        raise ValidationError("Use an interval of 60, 300 or 900 seconds. Minute grain requires 60.")
    threshold = None
    if "threshold" in request:
        try:
            threshold = float(request["threshold"])
        except (ValueError, TypeError, OverflowError) as exc:
            raise ValidationError("Supply a finite numeric threshold.") from exc
        metrics = request.get("metrics")
        if (type(request["threshold"]) is bool or not math.isfinite(threshold) or threshold < 0
                or not request.get("summary") or not isinstance(metrics, list) or len(metrics) != 1):
            raise ValidationError("Use a nonnegative threshold with --summary and one metric.")
    return strategy, interval, threshold


def statistics(samples, period, start, end, threshold):
    """Count only returned bucket spans, clipped to the next sample and exclusive end."""
    values = sorted(v for _, v in samples)
    spans = [min(stamp + period, samples[i + 1][0] if i + 1 < len(samples) else end) - stamp
             for i, (stamp, _) in enumerate(samples)]
    result = {
        "percentileMethod": "nearest_rank", "bucketSeconds": sum(spans),
        "bucketCoverageRatio": sum(spans) / (end - start),
        "peakTime": _peak(samples)[0] if samples else None,
        **{f"p{p}": values[math.ceil(len(values) * p / 100) - 1] if values else None for p in (50, 90, 95, 99)},
    }
    if threshold is not None:
        result.update(threshold=threshold, bucketSecondsAtOrAboveThreshold=sum(
            span for span, (_, value) in zip(spans, samples) if value >= threshold
        ) if samples else None)
    return result
