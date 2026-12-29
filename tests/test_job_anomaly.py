"""Project-bounded anomaly candidates from the MaxCompute observation API."""
from unittest.mock import Mock

import pytest

from maxc_cli.exceptions import BackendConnectionError, PermissionDeniedError, ValidationError
from maxc_cli.workflows.operations import OperationWorkflows

pytestmark = pytest.mark.unit
WINDOW = {"start": "2026-01-01T00:00:00Z", "end": "2026-01-01T01:00:00Z"}
START = 1767225600
ROW = {"projectName": "demo", "instId": "i1", "region": "cn-hangzhou", "endAtTime": START,
       "anomalyType": "1010", "anomalyTypeNames": ["memory"], "totalSeconds": 300, "tsP95": 100,
       "cpuP95": 0, "cpuUsage": 50, "sampleCount": 17, "severity": "HIGH"}


def source(*rows, **extra):
    api = Mock(region="cn-hangzhou")
    api.maxcompute.return_value = ({"anomalyJobInfoList": list(rows), "totalCount": len(rows), **extra},
                                   {"requestId": "req"})
    return api


def read(api, **kwargs):
    return OperationWorkflows()._ops_job_anomaly(api, "job_anomaly_list",
                                                {"project": "demo", "window": WINDOW, **kwargs})


def test_wire_and_evidence():
    api = source(ROW)
    data = read(api, types=["time"])
    api.maxcompute.assert_called_once_with("ListAnomalyJobInfos", "/api/v1/jobs/anomaly",
        query={"projectList": "demo", "from": START, "to": START + 3600, "maxResults": 20,
               "orderColumn": "anomalyScore", "ascOrder": False})
    item, = data["items"]
    assert item["jobRef"] == {"project": "demo", "instanceId": "i1"}
    assert item["anomaly"]["types"] == ["time", "memory"]
    assert item["metrics"]["durationSeconds"]["ratioToP95"] == 3
    assert item["metrics"]["cpuUsage"]["ratioToP95"] is None
    assert data["provenance"]["requestId"] == "req"


def test_empty_filtered_page_and_continuation():
    api = source(dict(ROW, endAtTime=START+3600), nextToken="more", totalCount=2)
    data = read(api, page={"limit": 1})
    assert not data["items"] and data["sourceTotalCount"] == 2
    assert data["coverage"]["outsideWindow"] == 1
    page = {"cursor": data["nextCursor"], "limit": 1}
    for change in ({"project": "other"}, {"types": ["time"]}, {"status": "failed"}):
        with pytest.raises(ValidationError):
            read(api, page=page, **change)
    api = source(ROW, totalCount=2)
    assert read(api, page=page)["nextCursor"] is None
    assert api.maxcompute.call_args.kwargs["query"]["nextToken"] == "more"


@pytest.mark.parametrize("change", [{"projectName": "other"}, {"region": "cn-shanghai"}, {"instId": ""}])
def test_scope_mismatch(change):
    with pytest.raises(BackendConnectionError):
        read(source(dict(ROW, **change)))


def test_reject_invalid_input_before_request():
    api = source()
    for change in ({"project": ""}, {"scope": "principal"}, {"instanceIds": ["a,b"]},
                   {"window": dict(WINDOW, end="2026-01-10T00:00:00Z")}, {"page": {"limit": 101}}):
        with pytest.raises(ValidationError):
            read(api, **change)
    api.maxcompute.assert_not_called()


def test_no_fallback_on_permission_error():
    api = source()
    api.maxcompute.side_effect = PermissionDeniedError("denied")
    with pytest.raises(PermissionDeniedError):
        read(api)
    assert api.maxcompute.call_count == 1


def test_running_snapshot_is_not_an_in_window_completion():
    row = dict(ROW, status="running", endAtTime=0, cpuUsage=-1)
    data = read(source(row), status="running")
    assert not data["items"]
    snapshot, = data["unverifiedItems"]
    assert snapshot["endAtTime"] is None
    assert snapshot["metrics"]["cpuUsage"]["actual"] is None
    assert data["coverage"]["unknownEndTime"] == 1


def test_explicit_scope_and_quota():
    for scope, extra in [({"scope": "principal"}, {}), ({"quota": {"name": "etl"}}, {"quotaNicknameList": "etl"})]:
        api = source()
        data = OperationWorkflows()._ops_job_anomaly(api, "job_anomaly_list", {"window": WINDOW, **scope})
        query = api.maxcompute.call_args.kwargs["query"]
        assert "projectList" not in query and extra.items() <= query.items()
        assert data["coverage"]["freshnessVerified"] is False


def test_all_bit_combinations_and_missing_type():
    for n in range(1, 16):
        row = dict(ROW, anomalyType=format(n, "04b"))
        expected = [name for mask, name in [(8, "time"), (4, "cpu"), (2, "memory"), (1, "input-bytes")] if n & mask]
        assert read(source(row))["items"][0]["anomaly"]["types"] == expected
    assert read(source(dict(ROW, anomalyType="9")))["coverage"]["unknownType"] == 1


def test_large_filters_keep_cursor_usable_and_bound():
    ids = ["i" * 90 + str(i) for i in range(100)]
    first = read(source(dict(ROW, instId=ids[0]), nextToken="more", totalCount=2), instanceIds=ids)
    page = {"cursor": first["nextCursor"]}
    assert len(page["cursor"]) < 8192
    assert read(source(), instanceIds=ids, page=page)["items"] == []
    with pytest.raises(ValidationError):
        read(source(), instanceIds=ids[1:], page=page)


def test_truncated_or_repeated_page_is_not_a_clean_result():
    with pytest.raises(BackendConnectionError):
        read(source(ROW, totalCount=2))
    api = source(ROW, totalCount=2, nextToken="loop")
    cursor = read(api)["nextCursor"]
    with pytest.raises(BackendConnectionError):
        read(api, page={"cursor": cursor})
