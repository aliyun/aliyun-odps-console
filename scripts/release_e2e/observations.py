"""Signed, read-only job and resource observations through the installed CLI."""

import json
import time
from datetime import datetime, timezone

# The CLI accepts only the last 45 days. Request a time between sample boundaries.
MINUTE = (int(time.time()) // 60 - 5) * 60
START = 1767225600
WINDOW = ["--start", "2026-01-01T00:00:00Z", "--end", "2026-01-01T01:00:00Z"]
PROJECT = ["--project", "test_project"]
JOB = [*PROJECT, "--instance", "sample-job"]


def response(action, path, query, body):
    """Match only these cases. Other reads still exercise the denial contract."""
    target = {"project": ["test_project"], "instanceId": ["sample-job"]}
    if action == "GetJobAnalyzeQuotaUsage" and query == target and not body:
        return {"timestamps": [START, START + 60, START + 180], "jobWaiting": [0, 5, None],
                "quotaUsage": [4, 9, 8], "quotaLimit": [0, 10, 10]}
    if action == "GetJobAnalyzeQuotaDistribution" and not body:
        if query == {**target, "quotaNickname": ["analytics"], "timestamp": [str(MINUTE + 35)]}:
            return {"currentTime": MINUTE, "quotaNickname": "analytics",
                    "running": {"totalCu": 10, "currentJob": {"instanceId": "sample-job", "cu": 7}}}
    if action == "GetJobInfo" and not query and not body:
        for instance, duration in (("sample-job", 8), ("reference-job", 2)):
            if path == f"/api/v1/jobs/{instance}/info":
                return {"project": "test_project", "region": "cn-shanghai", "instanceId": instance,
                        "signature": "same", "runningTime": duration, "inputBytes": 0}
    if action == "GetProject" and query == {"verbose": ["true"]} and not body:
        return {"name": "test_project", "regionId": "cn-shanghai", "superAdmins": ["fixture-admin"],
                "securityProperties": {"label": True}}
    if action == "QueryQuotaMetric" and body and query == {
        "startTime": [str(START)], "endTime": [str(START + 3599)], "strategy": ["avg"]
    } and json.loads(body) == {"nickname": "analytics", "interval": 300}:
        return {"name": "cpu", "period": 300, "metrics": [
            {"metric": {"type": "used", "unit": "Core"}, "values": [[START, 2], [START + 600, 5]]}
        ]}
    if action == "QueryTunnelMetricDetail" and body and query == {
        "startTime": [str(START)], "endTime": [str(START + 3600)]
    } and json.loads(body) == {
        "project": "test_project", "limit": 20, "groupList": ["table", "operation", "code"],
        "operationList": ["upload", "download"], "tableList": ["orders"],
    }:
        return {"metrics": [{"table": "orders", "operation": "download", "code": "OK", "count": 7}]}
    return None


def exercise(cli, traffic, check_exchange, request_id):
    def read(name, args, wire):
        data = check_exchange(cli, name, args, wire, traffic)
        source = data.get("provenance")
        sources = source if isinstance(source, list) else [source]
        cli.expect(name, [item.get("requestId") if item else None for item in sources]
                   == [request_id] * (2 if name == "job.compare" else 1), "Missing observation receipt")
        return data

    name = "job.quota-usage"
    usage = read(name, [*JOB, "--summary"], ["GET GetJobAnalyzeQuotaUsage /api/v1/jobs/analyze/quota/usage"])
    summary = usage.get("summary", {})
    cli.expect(name, summary.get("peakJobWaiting") == [START + 60, 5]
               and summary.get("waitingSampleRatio") == 0.5
               and summary.get("pairedSamples") == summary.get("waitingAndHighUtilizationSamples") == 1,
               "Waiting or utilization statistics bridged missing samples")

    name = "job.compare"
    comparison = read(name, [*JOB, "--reference", "reference-job"],
                      [f"GET GetJobInfo /api/v1/jobs/{job}/info" for job in ("sample-job", "reference-job")])
    changes = comparison.get("changes", {})
    cli.expect(name, comparison.get("sameSignature") is True
               and changes.get("runningTime") == {"delta": 6, "ratio": 4}
               and changes.get("inputBytes") == {"delta": 0, "ratio": None}, "Incorrect instance comparison")

    name = "quota.distribution"
    at = datetime.fromtimestamp(MINUTE + 35, timezone.utc).isoformat()
    dist = read(name, ["--quota", "analytics", "--at", at, *JOB],
                ["GET GetJobAnalyzeQuotaDistribution /api/v1/jobs/analyze/quota/distribution"])
    cli.expect(name, dist.get("requestedTime") == MINUTE + 35 and dist.get("currentTime") == MINUTE
               and dist.get("running", {}).get("currentJob") == {"instanceId": "sample-job", "cu": 7},
               "Distribution lost the actual sample time or current instance")

    name = "project.get"
    wire = ["GET GetProject /api/v1/projects/test_project"]
    selected = read(name, [*PROJECT, "--section", "security", "--section", "ip-whitelist"], wire)
    cli.expect(name, selected.get("sections") == {"security": {"securityProperties": {"label": True}},
                                                 "ip-whitelist": {}}
               and selected.get("missingSections") == ["ip-whitelist"], "Incorrect project section filtering")
    verbose = read(name, [*PROJECT, "--verbose"], wire)
    cli.expect(name, verbose.get("sections", {}).get("administrators") == {"superAdmins": ["fixture-admin"]},
               "Verbose project omitted administrators")

    name = "quota.metrics"
    metrics = read(name, ["--quota", "analytics", "--metric", "cpu", *WINDOW, "--aggregation", "avg",
                          "--interval", "300", "--threshold", "5", "--summary"],
                   ["GET QueryQuota /api/v1/quotas/analytics/query", "POST QueryQuotaMetric /api/v1/observations/quota/cpu"])
    series = (metrics.get("series") or [{}])[0]
    stats = series.get("statistics", {})
    cli.expect(name, series.get("bucketAggregation") == "avg" and stats.get("bucketSeconds") == 600
               and stats.get("bucketSecondsAtOrAboveThreshold") == 300
               and stats.get("p50") == 2 and stats.get("p95") == 5, "Incorrect bucket coverage or percentiles")

    name = "data.tunnel.detail"
    detail = read(name, [*PROJECT, "--metric", "request_detail", *WINDOW, "--table", "orders",
                         "--operation", "upload", "--operation", "download", "--group-by", "table",
                         "--group-by", "operation", "--group-by", "code"],
                  ["POST QueryTunnelMetricDetail /api/v1/observations/tunnel/request_detail/detail"])
    cli.expect(name, detail.get("value", {}).get("metrics") == [
        {"table": "orders", "operation": "download", "code": "OK", "count": 7}
    ], "Missing filtered Tunnel detail")
