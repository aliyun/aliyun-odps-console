import os
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from maxc_cli.exceptions import BackendConnectionError, FeatureUnavailableError, ValidationError
from maxc_cli.state.jobs import JobStore
from maxc_cli.workflows.quota_analysis import analysis_request, run_analysis

pytestmark = pytest.mark.unit


def request(mode="demand", **overrides):
    values = {
        "quota": "my_quota", "projects": None, "target_quota": None,
        "start": "2026-11-01", "end": "2026-11-07", "baselines": None, "targets": None,
    }
    return analysis_request(mode, **(values | overrides))


def test_quota_analysis_default_day_uses_timezone_and_explicit_day_wins(monkeypatch):
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 12, 6, 18, tzinfo=timezone.utc).astimezone(tz)

    monkeypatch.setattr("maxc_cli.workflows.quota_analysis.datetime", Clock)
    monkeypatch.setenv("TIMEZONE", "Asia/Shanghai")
    assert request(start=None, end=None)["endDate"] == "20261206"
    monkeypatch.setenv("TIMEZONE", "UTC")
    assert request(start=None, end=None)["endDate"] == "20261205"
    assert request()["endDate"] == "20261107"


class Source:
    region = "cn-shanghai"

    def __init__(self):
        self.calls = []
        self.create_result = {"analyzeId": "original-id"}
        self.http_code = 200
        self.read_result = {
            "nickname": "my_quota", "region": self.region, "beginDate": 20261101,
            "endDate": 20261107, "analyzeId": "original-id", "status": "pending",
        }

    def _request(self, action, path, **options):
        self.calls.append((action, path, options))
        return {"requestId": "source-request", "httpCode": self.http_code, "data": (
            self.create_result if action.startswith("Create") else self.read_result
        )}

    def provenance(self, action, request_id, *, service):
        return {"action": action, "requestId": request_id, "region": self.region, "provider": service}


def app(state_dir):
    return SimpleNamespace(
        remote_jobs=True, config=SimpleNamespace(state_dir=state_dir),
        _ensure_job_store=lambda: JobStore(state_dir),
    )


def test_resume_in_managed_turn_survives_per_invocation_home(tmp_path, monkeypatch):
    managed = tmp_path / "managed-turn"
    managed.mkdir(mode=0o700)
    monkeypatch.setenv("MAXC_MANAGED_SHELL_STATE", str(managed))
    source = Source()
    initiated = run_analysis(app(tmp_path / "first"), source, "demand", request=request(), wait=0, allow_write=True)
    ref = initiated.data["analysisRef"]
    assert initiated.status == "pending"
    assert initiated.data["stages"]["demand"]["analyzeId"] == "original-id"
    source.read_result.update(status="ok", quotaUsage=[{"normal": 8, "delayed": 0}] * 1440)
    completed = run_analysis(app(tmp_path / "second"), source, "resume", analysis_ref=ref, wait=0, allow_write=False)
    assert completed.status == "success"
    assert [call[0] for call in source.calls] == ["CreateQuotaHistoryRequestAnalysis", "GetQuotaHistoryRequestAnalysis"]
    assert not (tmp_path / "first").exists()
    assert not (tmp_path / "second").exists()
    assert "jobs.json" in os.listdir(managed)


def test_resume_never_replays_an_unverified_submission(tmp_path):
    source = Source()
    source.create_result = {"analyzeId": "../invalid"}
    app_context = app(tmp_path)
    with pytest.raises(BackendConnectionError, match="no valid analysis ID") as failed:
        run_analysis(app_context, source, "demand", request=request(), wait=0, allow_write=True)
    ref = failed.value.context["analysisRef"]
    with pytest.raises(BackendConnectionError, match="outcome cannot be resumed safely"):
        run_analysis(app_context, source, "resume", analysis_ref=ref, wait=0, allow_write=True)
    assert len(source.calls) == 1


@pytest.mark.parametrize("body", [None, {}, {"analyzeId": None}, {"analyzeId": ""}])
@pytest.mark.parametrize(("scope", "source_name"), [
    ({}, "selected Quota"),
    ({"quota": None, "projects": "my_project"}, "selected projects"),
    ({"quota": None, "projects": "my_project", "target_quota": "my_quota"}, "target Quota"),
])
def test_empty_submission_is_a_terminal_no_data_result(tmp_path, body, scope, source_name):
    source = Source()
    source.create_result = body
    app_context = app(tmp_path)
    result = run_analysis(app_context, source, "recommend", request=request("recommend", targets=["07:00=10m"], **scope),
                          wait=0, allow_write=True)
    assert result.status == "success"
    assert result.error is None
    assert result.data["analysisStatus"] == "no_data"
    assert result.data["reason"] == "insufficient_history"
    assert source_name in result.data["message"]
    assert "three" in result.data["message"]
    assert not result.agent_hints or not result.agent_hints.actions
    assert result.data["stages"]["demand"]["submitSource"]["requestId"] == "source-request"
    resumed = run_analysis(app_context, source, "resume", analysis_ref=result.data["analysisRef"],
                           wait=10, allow_write=True)
    assert resumed.data == result.data
    assert len(source.calls) == 1


def test_empty_rejected_submission_remains_an_error(tmp_path):
    source = Source()
    source.create_result = None
    source.http_code = 403
    with pytest.raises(BackendConnectionError, match="rejected this analysis request"):
        run_analysis(app(tmp_path), source, "demand", request=request(), wait=0, allow_write=True)


def test_unrecognized_submission_payload_remains_an_error(tmp_path):
    source = Source()
    source.create_result = {"unexpected": 1}
    with pytest.raises(BackendConnectionError, match="no valid analysis ID"):
        run_analysis(app(tmp_path), source, "demand", request=request(), wait=0, allow_write=True)


def test_empty_successful_profile_does_not_start_assessment(tmp_path):
    source = Source()
    source.read_result["status"] = "ok"
    with pytest.raises(FeatureUnavailableError, match="did not yield a usable"):
        run_analysis(app(tmp_path), source, "assess", request=request("assess", baselines=["07:00"]),
                     wait=10, allow_write=True)
    assert len(source.calls) == 2


@pytest.mark.parametrize("projects", ["foo,,bar", "foo,foo", "project.table"])
def test_project_analysis_requires_an_exact_distinct_scope(projects):
    with pytest.raises(ValidationError, match="distinct, exact project names"):
        request("recommend", quota=None, projects=projects, targets=["07:00=10m"])
