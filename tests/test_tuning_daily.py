from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from maxc_cli.exceptions import BackendConnectionError, ValidationError
from maxc_cli.workflows.operation_details import read_sql_ai_tuning
from maxc_cli.workflows.operation_sources import OperationSources


@pytest.fixture
def sdk(monkeypatch):
    client = Mock()
    monkeypatch.setattr("alibabacloud_tea_openapi.client.Client", lambda config: client)
    account = SimpleNamespace(access_id="fixture", secret_access_key="fixture")
    api = OperationSources(SimpleNamespace(settings={"region_name": "cn-hangzhou"},
                                          client=SimpleNamespace(account=account)))
    return api, client.call_api


def test_daily_tuning_and_incomplete_week(sdk):
    api, call = sdk
    days = [{"bizDate": f"2026010{i}", "periodicSqlJobCount": 4, "aiTuningAppliedJobCount": 3,
             "periodicSqlJobCuTotal": 9, "aiTuningSavedCuTotal": 1, "aiTuningCredits": 0.1,
             "totalSqlJobCuTotal": 15, "aiTuningAppliedCuTotal": 8, "sql": "private"} for i in range(1, 8)]
    call.return_value = {"body": {"dailySummary": days, "data": [days[0]], "requestId": "trace"}}
    req = {"section": "stats", "bizDate": "20260107", "includeDailySummary": True}
    result = read_sql_ai_tuning(api, req)
    _, request, runtime = call.call_args.args
    assert request.query == {"bizDate": "20260107", "includeDailySummary": "true"}
    assert runtime.read_timeout == 200000 and runtime.max_attempts == 1 and not runtime.autoretry
    assert result["weeklyCredits"] == "0.7" and result["weeklySavedCu"] == "7"
    assert result["rows"][0]["coveragePercent"] == 75
    assert result["dailySummary"][0]["optimizationPercent"] == 10
    assert "private" not in str(result)
    days[0]["aiTuningCredits"] = None
    assert "weeklyCredits" not in read_sql_ai_tuning(api, req)
    days[-1]["bizDate"] = days[0]["bizDate"]
    assert "weeklySavedCu" not in read_sql_ai_tuning(api, req)


def test_credits_inclusive_china_day(sdk):
    api, call = sdk
    call.return_value = {"body": {"data": {"totalCredits": 0, "recordCount": 2, "secret": "private"}}}
    req = {"section": "credits", "bizDate": "20260101"}
    result = read_sql_ai_tuning(api, req)
    options, request, runtime = call.call_args.args
    assert options.action == "GetMaxAgentQuotaUsageDetailStatistics"
    assert options.pathname == "/api/v1/maxAgentQuotaUsage/detail/statistics" and options.method == "GET"
    assert request.query == {"agentType": "Sql-Ai-Tuning", "startTime": "1767196800000", "endTime": "1767283199999"}
    assert runtime.read_timeout == 60000
    assert result["totalCredits"] == 0 and result["recordCount"] == 2 and "private" not in str(result)
    call.return_value = {"body": {"data": {}}}
    with pytest.raises(BackendConnectionError):
        read_sql_ai_tuning(api, req)
    for args in ({"bizDate": "20260229"}, {"limit": 1}, {"project": "other"}, {"includeDailySummary": True}):
        with pytest.raises(ValidationError):
            read_sql_ai_tuning(api, {**req, **args})
    assert call.call_count == 2


@pytest.mark.parametrize("section", ["savings-ranking", "top-jobs"])
def test_rankings(sdk, section):
    api, call = sdk
    row = {"projectName": "p", "signatureId": "sig", "jobCuTotal": 8, "periodicSqlJobCuTotal": 8,
           "aiTuningSavedCuTotal": 2, "periodicSqlJobCount": 0, "aiTuningCredits": 0, "sql": "private"}
    call.return_value = {"body": {"data": [row]}}
    limit = 1000 if section == "top-jobs" else 2147483647
    req = {"section": section, "bizDate": "20260101", "limit": limit}
    result = read_sql_ai_tuning(api, req)["rows"][0]
    assert call.call_args.args[2].read_timeout == 200000
    assert result["optimizationPercent"] == 20 and "coveragePercent" not in result and "sql" not in result
    if section == "top-jobs":
        assert result["signatureId"] == "sig" and result["jobCuTotal"] == 8
    else:
        assert result["aiTuningCredits"] == 0
    with pytest.raises(ValidationError):
        read_sql_ai_tuning(api, {**req, "limit": limit + 1})


@pytest.mark.parametrize("mode", ["sdk", "body", "transport"])
def test_timeout_is_not_retried(sdk, mode):
    api, call = sdk
    failure = RuntimeError("private")
    failure.status_code, failure.code, failure.data = 504, "SqlAiTuningStatsTimeout", {"RequestId": "trace"}
    if mode == "body":
        call.return_value = {"body": {"errorCode": failure.code, "httpCode": 504, "requestId": "trace", "success": False}}
    else:
        call.side_effect = failure if mode == "sdk" else TimeoutError()
    with pytest.raises(BackendConnectionError) as caught:
        read_sql_ai_tuning(api, {"section": "stats", "bizDate": "20260101"})
    error = caught.value.to_payload()
    assert not error.recoverable and call.call_count == 1
    assert "private" not in error.message
    if mode != "transport":
        assert error.context["requestId"] == "trace" and error.context["sourceCode"] == failure.code
