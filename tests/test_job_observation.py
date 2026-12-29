"""Read-only diagnostics, persisted responses and input boundaries."""

import json
from io import StringIO
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from maxc_cli import cli
from maxc_cli.exceptions import BackendConnectionError, ValidationError
from maxc_cli.models import Envelope
from maxc_cli.workflows import job_observation as obs
from maxc_cli.workflows.operation_details import read_tunnel_detail
from maxc_cli.workflows.operation_sources import OperationSources
from maxc_cli.workflows.operations import OperationWorkflows

pytestmark = pytest.mark.unit
START = 1767225600
WINDOW = {"start": "2026-01-01T00:00:00Z", "end": "2026-01-01T01:00:00Z"}
JOB = {"project": "demo", "instanceId": "job1"}
DIST = {"quota": {"name": "pool"}, "at": "2026-01-01T08:00:35+08:00"}


def source(data):
    return SimpleNamespace(region="cn-shanghai", maxcompute=Mock(return_value=(data, {"requestId": "r1"})))


def test_usage_without_interpolation():
    data = {"timestamps": [START, START + 60, START + 180], "jobUsage": [1, 2, None],
            "jobWaiting": [0, 5, None], "quotaUsage": [4, 9, 8], "quotaLimit": [0, 10, 10]}
    api = source(data)
    raw = obs.quota_usage(api, JOB)
    assert raw["timestamps"] == data["timestamps"]
    assert raw["jobUsage"][-1] is None and "quotaWaiting" not in raw
    api.maxcompute.assert_called_once_with("GetJobAnalyzeQuotaUsage", "/api/v1/jobs/analyze/quota/usage", query=JOB)
    result = obs.quota_usage(api, {**JOB, "summary": True})
    assert result["coverage"]["missingSeries"] == ["quotaWaiting"]
    summary = result["summary"]
    assert summary["peakJobWaiting"] == (START + 60, 5)
    assert summary["waitingSampleRatio"] == 0.5
    assert summary["peakQuotaUtilization"] == (START + 60, 0.9)
    assert summary["waitingAndHighUtilizationSamples"] == summary["pairedSamples"] == 1


@pytest.mark.parametrize("data", [{"timestamps": []}, {"timestamps": [START], "jobUsage": [1]}])
def test_no_fictitious_wait_or_quota(data):
    result = obs.quota_usage(source(data), {**JOB, "summary": True})["summary"]
    assert all(result[k] is None for k in ("peakQuotaUtilization", "waitingSampleRatio", "waitingAndHighUtilizationSamples"))


@pytest.mark.parametrize("data", [{"timestamps": [1, 1]}, {"timestamps": [START], "jobUsage": []},
                                   {"timestamps": [1], "quotaUsage": [True]}, {"timestamps": [START * 1000]},
                                   {"timestamps": [], "instanceId": "another"}])
def test_reject_misaligned_data(data):
    with pytest.raises(BackendConnectionError):
        obs.quota_usage(source(data), JOB)


def test_distribution_reports_actual_minute_and_exact_instance(monkeypatch):
    monkeypatch.setattr(obs.time, "time", lambda: START + 120)
    row = {"priority": 1, "cu": 9, "jobCount": 1, "percent": 0.9}
    api = source({"currentTime": START + 60, "quotaNickname": "pool", "running": {
        "distribution": [row], "currentJob": {"instanceId": "job1", "priority": 1}, "totalCu": 10}})
    data = obs.distribution(api, {**DIST, **JOB})
    assert data["requestedTime"] == START + 35 and data["currentTime"] == START + 60
    assert data["running"]["distribution"] == [row] and "waiting" not in data
    assert api.maxcompute.call_args.kwargs["query"] == {"quotaNickname": "pool", **JOB, "timestamp": START + 35}
    assert obs.distribution(source({"currentTime": 0}), DIST)["currentTime"] is None
    with pytest.raises(BackendConnectionError):
        obs.distribution(api, {**DIST, **JOB, "instanceId": "other"})


@pytest.mark.parametrize("extra", [{"at": "2026-01-01T08:00:00"}, {"at": "bad"}, {"instanceId": "id"},
                                    {"project": "demo"}, {"quota": {"name": "pool", "parent": {"name": "p"}}}])
def test_distribution_rejects_ambiguous_requests(monkeypatch, extra):
    monkeypatch.setattr(obs.time, "time", lambda: START + 120)
    api = source({})
    with pytest.raises(ValidationError):
        obs.distribution(api, {**DIST, **extra})
    api.maxcompute.assert_not_called()


def test_compare_two_verified_instances():
    api = source({})
    base = {**JOB, "region": api.region, "signature": "same", "inputBytes": 0}
    api.maxcompute.side_effect = [({**base, "runningTime": 8, "submittedAtTime": START, "cuUsage": 8,
                                   "endAtTime": 9999999999}, {}), ({**base, "instanceId": "job2",
                                                                   "runningTime": 2, "waitingTime": -1}, {})]
    result = obs.compare(api, {**JOB, "reference": "job2"}, OperationWorkflows()._ops_job_info)
    assert result["changes"]["runningTime"] == {"delta": 6, "ratio": 4}
    assert result["changes"]["inputBytes"] == {"delta": 0, "ratio": None}
    assert result["changes"]["waitingTime"] == {"delta": None, "ratio": None}
    assert result["instance"]["endAtTime"] is None and result["instance"]["cuUsage"] is None
    assert result["sameSignature"] and len(result["provenance"]) == 2
    assert all(call.kwargs["not_found_if_empty"] for call in api.maxcompute.call_args_list)


@pytest.mark.parametrize("mismatch", [{"project": "other"}, {"region": "elsewhere"}, {"instanceId": "job3"}])
def test_compare_fails_closed(mismatch):
    api = source({**JOB, "region": "cn-shanghai", **mismatch})
    with pytest.raises(BackendConnectionError):
        obs.compare(api, {**JOB, "reference": "job2"}, OperationWorkflows()._ops_job_info)
    with pytest.raises(ValidationError):
        obs.compare(api, {**JOB, "reference": "job1"}, OperationWorkflows()._ops_job_info)


def test_project_only_requested_sections_are_emitted():
    backend = SimpleNamespace(settings={"region_name": "cn-shanghai"})
    api = OperationSources(backend)
    api._request = Mock(return_value={"data": {"name": "demo", "regionId": api.region, "superAdmins": ["admin"],
                                              "securityProperties": {"label": True}, "extra": "private"}})
    result = obs.project_snapshot(api, {"project": "demo", "sections": ["security", "ip-whitelist"]})
    assert result["sections"] == {"security": {"securityProperties": {"label": True}}, "ip-whitelist": {}}
    assert result["missingSections"] == ["ip-whitelist"]
    assert api._request.call_args.kwargs["query"] == {"verbose": "true"}
    api._request.return_value["data"]["name"] = "wrong"
    with pytest.raises(BackendConnectionError):
        obs.project_snapshot(api, {"project": "demo"})


@pytest.mark.parametrize("options", [[], ["--key", "a"], ["--section", "security"], ["--verbose"]])
def test_project_original_and_detailed_routes(monkeypatch, options):
    app = Mock()
    app.ops_read.return_value = app.native_project.return_value = Envelope(
        command="meta.project.get", status="success", data={"description": "项目 α"})
    monkeypatch.setattr(cli, "MaxCApp", lambda **kwargs: app)
    out = StringIO()
    assert cli.run(["project", "get", "--project", "demo", *options, "--json"], stdout=out) == 0
    assert json.loads(out.getvalue())["data"]["description"] == "项目 α"
    detailed = "--section" in options or "--verbose" in options
    assert app.ops_read.called == detailed and app.native_project.called != detailed


@pytest.mark.parametrize("interval", [60, 300, 900])
@pytest.mark.parametrize("aggregation", ["max", "avg"])
def test_bucket_summary(interval, aggregation):
    backend = OperationWorkflows()
    backend._quota_detail = Mock(return_value=({"name": "pool"}, {}, None))
    samples = [[START, 2], [START + 2 * interval, 5]]
    api = source({"name": "cpu", "period": interval, "metrics": [
        {"metric": {"type": "used", "unit": "Core"}, "values": samples}]})
    result = backend._ops_metrics(api, "quota_metrics_query", {"window": WINDOW, "quota": {"name": "pool"},
                                  "metrics": ["cpu"], "summary": True, "interval": interval,
                                  "aggregation": aggregation, "threshold": "4"})
    assert api.maxcompute.call_args.kwargs["body"]["interval"] == interval
    assert api.maxcompute.call_args.kwargs["query"]["strategy"] == aggregation
    stats = result["series"][0]["statistics"]
    assert stats["bucketSeconds"] == 2 * interval and stats["bucketSecondsAtOrAboveThreshold"] == interval
    assert stats["peakTime"] == START + 2 * interval and stats["p50"] == 2 and stats["p95"] == 5


@pytest.mark.parametrize("extra", [{"interval": 61}, {"interval": 300, "grain": "minute"}, {"aggregation": "sum"},
                                    {"threshold": "nan"}, {"threshold": 1, "summary": False}])
def test_invalid_buckets_and_empty_summary(extra):
    with pytest.raises(ValidationError):
        obs.metric_options({"metrics": ["cpu"], "summary": True, **extra})
    stats = obs.statistics([], 60, START, START + 3600, 1)
    assert stats["bucketCoverageRatio"] == 0 and stats["p95"] is None and stats["bucketSecondsAtOrAboveThreshold"] is None


def test_transfer_filters_and_grouping():
    api = Mock()
    api.read.return_value = {"data": {"metrics": []}}
    request = {"project": "demo", "metric": "request_detail", "window": WINDOW, "tableList": ["orders"],
               "groupList": ["table", "operation", "code"], "operationList": ["upload", "download"]}
    read_tunnel_detail(api, request)
    assert api.read.call_args.kwargs["body"] == {k: request[k] for k in
        ("project", "tableList", "operationList", "groupList")} | {"limit": 20}
    for bad in ({"metric": "slot_usage_detail"}, {"operationList": ["unknown"]},
                {"tableList": ["*"]}, {"groupList": ["project", "project"]}):
        with pytest.raises(ValidationError):
            read_tunnel_detail(api, {**request, **bad})
    api.read.assert_called_once()


@pytest.mark.parametrize("options", [["--key", "name", "--verbose"], ["--section", "basic", "--verbose"]])
def test_project_conflicting_modes_are_not_sent(monkeypatch, options):
    app = Mock()
    monkeypatch.setattr(cli, "MaxCApp", lambda **kwargs: app)
    out = StringIO()
    assert cli.run(["project", "get", "--project", "demo", *options, "--json"], stdout=out) != 0
    assert json.loads(out.getvalue())["error"]["code"] == "VALIDATION_ERROR"
    app.ops_read.assert_not_called()
    app.native_project.assert_not_called()


def test_distribution_does_not_relabel_unrelated_samples(monkeypatch):
    monkeypatch.setattr(obs.time, "time", lambda: START + 200)
    for reply in ({"currentTime": START - 60}, {"currentTime": START, "quotaNickname": "other"},
                  {"currentTime": 0, "waiting": {"totalCu": 1}}):
        with pytest.raises(BackendConnectionError):
            obs.distribution(source(reply), DIST)


def test_quota_summary_preserves_coverage_gaps_and_end():
    stats = obs.statistics([[START, 10], [START + 180, 12]], 60, START, START + 210, 10)
    assert stats["bucketSeconds"] == stats["bucketSecondsAtOrAboveThreshold"] == 90
    assert stats["bucketCoverageRatio"] == 90 / 210
