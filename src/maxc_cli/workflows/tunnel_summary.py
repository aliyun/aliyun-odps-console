"""Aggregate one exact scope of Tunnel metrics from the signed OpenAPI."""

import math
from statistics import fmean

from ..exceptions import BackendConnectionError, ValidationError

_METRICS = {
    "throughput": ("throughput", "throughput", None),
    "slot": ("slot_usage", "used", "slot_max"),
    "request": ("request", "success", "request"),
}


def _read(api, metric, start, end, body, *, expected_quota, tenant):
    from .operations import response_list

    data, source = api.maxcompute(
        "QueryTunnelMetric", f"/api/v1/observations/tunnel/{metric}", method="POST", body=body,
        query={"startTime": start, "endTime": end - 1, "strategy": "max"},
    )
    period = data.get("period")
    if data.get("name") != metric or type(period) is not int or period not in {60, 300, 900, 1800}:
        raise BackendConnectionError("The Tunnel source returned a different metric or sampling period.", context=source)
    series = response_list(data, "metrics", 1)
    if not series:
        return {}, None, period, source
    labels = series[0].get("metric")
    points = series[0].get("values")
    if (not isinstance(labels, dict) or ("project" in body and labels.get("project") != body["project"])
            or (expected_quota and labels.get("quota", expected_quota if "project" in body else None) != expected_quota)
            or (tenant and (str(labels.get("tenant", "")) != tenant or labels.get("region") != api.region))
            or not isinstance(points, list) or len(points) > 10080):
        raise BackendConnectionError("The Tunnel source did not verify the exact requested scope.", context=source)
    samples = {}
    for point in points:
        if (not isinstance(point, list) or len(point) != 2
                or type(point[0]) not in (int, float) or not start <= point[0] < end
                or point[0] != int(point[0]) or point[0] in samples
                or type(point[1]) not in (int, float) or not math.isfinite(point[1]) or point[1] < 0):
            raise BackendConnectionError("The Tunnel source returned invalid or out-of-window samples.", context=source)
        samples[int(point[0])] = point[1]
    unit = labels.get("unit")
    return samples, unit if isinstance(unit, str) and len(unit) <= 128 else None, period, source


def _summary(samples, unit):
    if not samples:
        return {"count": 0, "unit": unit}
    first, last = min(samples), max(samples)
    minimum = min(samples, key=samples.get)
    maximum = max(samples, key=samples.get)
    return {
        "count": len(samples), "unit": unit, "first": [first, samples[first]], "latest": [last, samples[last]],
        "average": fmean(samples.values()), "min": [minimum, samples[minimum]], "max": [maximum, samples[maximum]],
        "change": samples[last] - samples[first],
    }


def summarize_tunnel(api, metric, body, start, end, *, expected_quota, tenant, target, window):
    if not isinstance(metric, str) or metric not in _METRICS:
        raise ValidationError("Select slot, throughput, or request.")
    numerator, label, denominator = _METRICS[metric]
    filters = dict(body, codeList=[200, 201]) if metric == "request" else body
    samples, unit, period, source = _read(
        api, numerator, start, end, filters, expected_quota=expected_quota, tenant=tenant,
    )
    result = {
        "metric": metric, "target": target, "window": window, "periodSeconds": period,
        label: _summary(samples, unit), "sources": [source],
        "coverage": {"complete": False, "aggregation": "max", "timestampUnit": "unix_seconds"},
    }
    if denominator is not None:
        totals, total_unit, total_period, total_source = _read(
            api, denominator, start, end, body, expected_quota=expected_quota, tenant=tenant,
        )
        result["total"] = _summary(totals, total_unit)
        result["sources"].append(total_source)
        ratios = {}
        if total_period == period:
            ratios = {stamp: samples[stamp] / totals[stamp] for stamp in sorted(samples.keys() & totals.keys())
                      if 0 < totals[stamp] and samples[stamp] <= totals[stamp]}
        result["utilization" if metric == "slot" else "successRate"] = _summary(ratios, "fraction")
        result["coverage"].update(
            pairedSamples=len(ratios), numeratorSamples=len(samples), denominatorSamples=len(totals),
            periodsMatch=period == total_period,
        )
        if metric == "slot" and ratios:
            result["highUtilizationFraction"] = sum(rate > 0.8 for rate in ratios.values()) / len(ratios)
    return result
