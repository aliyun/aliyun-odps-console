"""ListJobInfos may return -1 for resource metrics, including SQLCost and cancelled jobs."""

import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from maxc_cli.exceptions import BackendConnectionError, FeatureUnavailableError, ValidationError
from maxc_cli.workflows.operations import JOB_SORT_METRICS, OperationWorkflows

pytestmark = pytest.mark.unit

WINDOW = {"start": "2026-12-01", "end": "2026-12-08", "timezone": "Asia/Shanghai"}


def source(*pages, total=None, mutate=None):
    def read(action, path, *, method, body, query):
        assert (action, path, method) == ("ListJobInfos", "/api/v1/jobs", "POST")
        assert query["ascOrder"] is False and 0 < body["to"] - body["from"] <= 7 * 86400
        seq = api.maxcompute.call_count
        rows = [
            {"project": "bird", "instanceId": f"job-{seq}-{i}", "region": "cn-shanghai",
             "jobType": "SQLCost" if value == -1 else "SQL", "submittedAtTime": body["from"],
             query["orderColumn"]: value}
            for i, value in enumerate(pages[seq - 1])
        ]
        if mutate:
            mutate(rows)
        return ({"pageNumber": query["pageNumber"], "pageSize": query["pageSize"],
                 "totalCount": len(rows) if total is None else total, "jobInfoList": rows},
                {"action": action, "requestId": str(seq)})

    api = SimpleNamespace(region="cn-shanghai", maxcompute=Mock(side_effect=read))
    return api


def top(api, metric="cpu", **kw):
    request = {"project": "bird", "window": WINDOW, "metric": metric, **kw}
    return OperationWorkflows()._ops_jobs(api, "job_top_list", request)


@pytest.mark.parametrize("metric", ["cpu", "memory", "input_bytes"])
def test_missing_metric_is_not_zero_or_a_network_failure(metric):
    data = top(source([4, 0, -1.0]), metric)
    assert data["sourceField"] == JOB_SORT_METRICS[metric]
    assert [r["metricValue"] for r in data["runs"]] == [4, 0]
    assert data["total"] == 3 and data["nextCursor"] is None
    assert data["coverage"]["sourceRows"] == 3
    assert data["coverage"]["unavailableMetricRows"] == 1
    assert data["coverage"]["complete"] is False


def test_unavailable_page_keeps_source_pagination_and_scope():
    api = source([-1, -1], [-1], total=3, mutate=lambda rows: rows[0].update(jobType="KUBE"))
    first = top(api, page={"limit": 2})
    assert not first["runs"] and first["nextCursor"] and first["total"] == 3
    page = {"limit": 2, "cursor": first["nextCursor"]}
    with pytest.raises(ValidationError):
        top(api, metric="memory", page=page)
    last = top(api, page=page)
    assert not last["runs"] and last["nextCursor"] is None
    assert last["coverage"]["unavailableMetricRows"] == 1
    assert api.maxcompute.call_args.kwargs["query"]["pageNumber"] == 2
    empty = top(source([]))
    assert empty["coverage"]["complete"] and empty["total"] == 0


@pytest.mark.parametrize("values", [[1, -1, 3], [None], [False], ["1"], [float("nan")], [float("inf")], [-2]])
def test_bad_metric_or_real_inversion_fails_without_network_retry(values):
    with pytest.raises(FeatureUnavailableError) as caught:
        top(source(values))
    assert not caught.value.recoverable


def test_check_scope_before_excluding_unavailable_values():
    with pytest.raises(BackendConnectionError, match="outside"):
        top(source([-1], mutate=lambda rows: rows[0].update(project="elsewhere")))
    with pytest.raises(FeatureUnavailableError):
        top(source([-1]), "duration")


def test_month_splits_with_frozen_bounds_scope_and_top_limit():
    api = source([10, 5], [12, -1], [9, 0])
    window = dict(WINDOW, end="2026-12-18")
    result = top(api, window=window, page={"limit": 2})
    assert [r["metricValue"] for r in result["runs"]] == [12, 10]
    assert result["total"] == 6 and result["window"] == window
    assert result["coverage"]["sourceRows"] == 6
    assert result["coverage"]["unavailableMetricRows"] == 1
    assert not result["coverage"]["complete"] and not result["coverage"]["snapshotStable"]
    assert len(result["windows"]) == 3 and result["nextCursor"] is None
    bodies = [call.kwargs["body"] for call in api.maxcompute.call_args_list]
    assert all(body["projectList"] == ["bird"] for body in bodies)
    assert [b["from"] for b in bodies] == [1796054400, 1796659200, 1797264000]
    assert [b["to"] for b in bodies] == [1796659200, 1797264000, 1797523200]


def test_multi_window_rejects_cursor_or_out_of_range_before_any_read():
    api = source()
    with pytest.raises(ValidationError):
        top(api, window=dict(WINDOW, end="2026-12-10"), page={"cursor": "abc"})
    with pytest.raises(ValidationError):
        top(api, window=dict(WINDOW, end="2027-01-02"))
    api.maxcompute.assert_not_called()


def test_cli_top_help_describes_window_contract(tmp_path):
    env = {"HOME": str(tmp_path), "USERPROFILE": str(tmp_path), "PATH": os.environ["PATH"],
           "PYTHONIOENCODING": "utf-8", "PYTHONPATH": str(Path(__file__).resolve().parents[1] / "src")}
    result = subprocess.run([sys.executable, "-m", "maxc_cli", "job", "top", "--help"], env=env,
                            cwd=tmp_path, text=True, capture_output=True, timeout=20, check=True)
    assert "31 days" in " ".join(result.stdout.split())


def test_merge_deduplicates_job_refs_keeps_ties_and_preserves_filters():
    def jobs(rows):
        rows[0]["instanceId"] = "common"
        for row in rows:
            row.update(status="terminated", jobType="SQL")

    api = source([10, 8], [11, 8], mutate=jobs)
    result = top(api, window=dict(WINDOW, end="2026-12-15"),
                 filters={"status": "terminated", "jobType": "SQL"})
    assert [r["metricValue"] for r in result["runs"]] == [11, 8, 8]
    assert result["total"] == 4 and not result["coverage"]["complete"]
    assert result["filters"] == {"status": "terminated", "jobType": "SQL"}
    assert all(call.kwargs["body"]["statusList"] == ["terminated"] for call in api.maxcompute.call_args_list)


def test_bad_subwindow_does_not_return_a_partial_top_as_success():
    with pytest.raises(FeatureUnavailableError):
        top(source([42], [2, 5]), window=dict(WINDOW, end="2026-12-15"))


def test_long_window_exhaustion_and_truncation_are_distinct():
    window = dict(WINDOW, end="2026-12-15")
    full = top(source([3], [7]), window=window)
    assert full["coverage"]["complete"] and full["total"] == 2
    partial = top(source([3], [7], total=2), window=window, page={"limit": 1})
    assert not partial["coverage"]["complete"] and partial["total"] == 4
    assert partial["runs"][0]["metricValue"] == 7
