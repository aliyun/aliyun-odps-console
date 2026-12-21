"""An estimate cache miss can start a project task on legacy deployments."""

import json
import subprocess
import sys
from unittest.mock import Mock

import pytest

from maxc_cli.exceptions import FeatureUnavailableError, ValidationError
from maxc_cli.workflows.operation_sources import OperationSources
from maxc_cli.workflows.operations import OperationWorkflows

pytestmark = pytest.mark.unit
DAYS = {"dayToLowFrequency": 30, "dayToLongTerm": 90}
PROJECT = {"project": "demo", **DAYS}


@pytest.mark.parametrize("view", ["table", "project"])
def test_start_requires_explicit_cli_opt_in(view):
    denied = subprocess.run(
        [sys.executable, "-m", "maxc_cli", "storage", "estimate", "--view", view,
         "--start-if-missing", "--stdin", "--json"],
        input=json.dumps(PROJECT), capture_output=True, text=True,
    )
    assert denied.returncode == 2
    assert json.loads(denied.stdout)["error"]["code"] == "WRITE_OPT_IN_REQUIRED"


@pytest.fixture
def backend(monkeypatch):
    monkeypatch.delenv("MAXCOMPUTE_STORAGE_ESTIMATE_LOOKUP_ONLY_SUPPORTED", raising=False)
    backend = OperationWorkflows()
    backend.settings = {"region_name": "cn-hangzhou"}
    backend.request = Mock(return_value={"data": None, "requestId": "fixture-start"})
    monkeypatch.setattr(OperationSources, "_request", backend.request)
    return backend


def test_unverified_read_and_invalid_estimate_make_no_requests(backend):
    request = {"section": "estimate-summary", **PROJECT}
    with pytest.raises(FeatureUnavailableError):
        backend.read_ops("storage_details_get", request)
    with pytest.raises(ValidationError):
        backend.read_ops("storage_details_get", {**request, "startIfMissing": True})
    with pytest.raises(ValidationError):
        backend.write_ops("storage.estimate", {**request, "dayToLongTerm": 15})
    with pytest.raises(ValidationError):
        backend.write_ops("storage.estimate", {**request, "section": "compare"})
    backend.request.assert_not_called()


def test_estimate_empty_response_is_not_success_evidence(backend):
    result = backend.write_ops("storage.estimate", {"section": "estimate-summary", **PROJECT})
    backend.request.assert_called_once_with("GetStorageSuggestionEstimateSummary",
        "/api/v1/observations/analysis/storage/cost/demo/estimateSummary", query=DAYS, write=True)
    assert result["value"] is None and result["status"] == "not_returned"
    assert result["provenance"]["requestId"] == "fixture-start"


def test_estimate_table_returns_source_scope_and_continuation(backend):
    data = {"pageInfo": {"totalCount": 12}, "date": "20261217",
            "storageSuggestionInfoList": [{"tableName": "orders"}]}
    backend.request.return_value = {"data": data, "requestId": "fixture-found"}
    table = {"schema": "sales", "table": "orders"}
    result = backend.write_ops("storage.estimate", {"section": "estimate", **PROJECT, **table, "page": {"limit": 10}})
    backend.request.assert_called_once_with("GetStorageSuggestionEstimateInfo",
        "/api/v1/observations/analysis/storage/cost/demo/estimateInfo",
        query={**DAYS, **table, "pageNumber": 1, "pageSize": 10}, write=True)
    assert result["value"] == data and result["status"] == "found" and result["nextCursor"]


def test_estimate_manifest_declares_conditional_write_only_on_estimate():
    run = subprocess.run([sys.executable, "-m", "maxc_cli", "agent", "manifest", "--json"],
                         check=True, capture_output=True, text=True)
    commands = json.loads(run.stdout)["data"]["commands"]
    writes = [(c["command"], e) for c in commands for e in c["effects"]
              if e["target"] == "storage_estimate_task"]
    (command, effect), = writes
    assert command == "storage.estimate"
    assert effect["required_flag"] == "--allow-write"
    assert effect["when"] == {"arg": "start_if_missing", "equals": True}


def test_cli_start_if_missing_dispatches_once(tmp_path):
    config = tmp_path / "config.json"
    config.write_text(json.dumps({
        "default_region": "cn-hangzhou", "state_dir": str(tmp_path / "state"),
        "auth": {"provider": "access_key", "access_id": "fixture", "secret_access_key": "fixture",
                 "endpoint": "https://service.cn-hangzhou.maxcompute.aliyun.com/api"},
    }))
    script = """
import runpy
from unittest.mock import patch
from maxc_cli.workflows.operation_sources import OperationSources

with patch.object(OperationSources, "_request", return_value={"data": None, "requestId": "fixture"}) as send:
    try:
        runpy.run_module("maxc_cli", run_name="__main__")
    finally:
        send.assert_called_once_with("GetStorageSuggestionEstimateSummary",
            "/api/v1/observations/analysis/storage/cost/demo/estimateSummary",
            query={"dayToLowFrequency": 30, "dayToLongTerm": 90}, write=True)
"""
    result = subprocess.run(
        [sys.executable, "-c", script, "--config", str(config), "storage", "estimate", "--view", "project",
         "--start-if-missing", "--allow-write", "--stdin", "--json"],
        input=json.dumps(PROJECT), capture_output=True, text=True, timeout=20,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    data = json.loads(result.stdout)["data"]
    assert data["value"] is None and data["status"] == "not_returned"
