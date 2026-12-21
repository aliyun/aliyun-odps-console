"""Single-day storage type breakdown for an explicitly selected principal."""

import json
import subprocess
import sys
from unittest.mock import Mock

import pytest

from maxc_cli.exceptions import BackendConnectionError, FeatureUnavailableError, ValidationError
from maxc_cli.workflows.operation_details import read_storage_trend

pytestmark = pytest.mark.unit
REQUEST = {"scope": {"kind": "principal"}, "date": "20261201", "metric": "size", "aggregation": "type"}


def test_storage_day_cli_preserves_source_values_and_scopes_the_request(tmp_path, monkeypatch):
    monkeypatch.setenv("TIMEZONE", "Asia/Shanghai")
    config = tmp_path / "config.json"
    config.write_text(json.dumps({
        "default_region": "cn-hangzhou", "default_project": "demo", "state_dir": str(tmp_path / "state"),
        "auth": {"provider": "access_key", "access_id": "fixture", "secret_access_key": "fixture",
                 "endpoint": "https://service.cn-hangzhou.maxcompute.aliyun.com/api"},
    }))
    script = """
import runpy
from unittest.mock import patch
from maxc_cli.workflows.operation_sources import OperationSources

rows = [{"storageType": "$sum", "usage": 12.5, "unit": "GB"},
        {"storageType": "STANDARD", "usage": 5, "unit": "GB", "dailyStorageMetrics": [
            {"dateTime": "20261201", "usage": 5, "unit": "GB", "percentage": 40.0}]}]
with patch.object(OperationSources, "_request", return_value={"data": rows, "requestId": "storage-day"}) as send:
    try:
        runpy.run_module("maxc_cli", run_name="__main__")
    finally:
        send.assert_called_once_with("SumStorageMetricsByType", "/api/v1/storageMetrics/sumByType",
            method="POST", query={}, service="maxcompute", body={"statsType": "STORAGE_TYPE",
            "startDate": 1796054400000, "endDate": 1796140799999})
"""
    process = subprocess.run(
        [sys.executable, "-c", script, "--config", str(config), "storage", "trend", "--stdin", "--json"],
        input=json.dumps(REQUEST), capture_output=True, text=True, timeout=20,
    )
    assert process.returncode == 0, process.stdout + process.stderr
    result = json.loads(process.stdout)
    assert result["status"] == "success"
    data = result["data"]
    assert data["target"] == REQUEST and not data["coverage"]["complete"]
    assert data["provenance"]["region"] == "cn-hangzhou" and data["provenance"]["requestId"] == "storage-day"
    total, standard = data["value"]
    assert total == {"storageType": "$sum", "usage": 12.5, "unit": "GB"}
    assert standard["dailyStorageMetrics"] == [{"dateTime": "20261201", "usage": 5, "unit": "GB", "percentage": 40}]


@pytest.mark.parametrize("invalid", [
    {"project": "demo"}, {"scope": {"kind": "project", "name": "demo"}}, {"scope": None},
    {"scope": {"kind": "principal", "project": "demo"}}, {"window": {}}, {"types": []},
    {"aggregation": "date"}, {"statsType": "PROJECT"}, {"date": "20260229"}, {"date": "99991231"},
    {"aggregation": None}, {"metric": "amount"}, {"date": "2026-12-01"},
])
def test_storage_day_rejects_ambiguous_or_invalid_targets_before_io(monkeypatch, invalid):
    monkeypatch.setenv("TIMEZONE", "Asia/Shanghai")
    api = Mock()
    with pytest.raises(ValidationError):
        read_storage_trend(api, {**REQUEST, **invalid})
    api.read.assert_not_called()


def test_storage_day_never_guesses_timezone_or_relabels_other_dates(monkeypatch):
    api = Mock()
    monkeypatch.delenv("TIMEZONE", raising=False)
    with pytest.raises(FeatureUnavailableError):
        read_storage_trend(api, REQUEST)
    with pytest.raises(ValidationError):
        read_storage_trend(api, {key: value for key, value in REQUEST.items() if key != "scope"})
    api.read.assert_not_called()
    monkeypatch.setenv("TIMEZONE", "Asia/Shanghai")
    api.read.return_value = {"data": [{"storageType": "STANDARD", "dailyStorageMetrics": [{"dateTime": "20261202"}]}]}
    with pytest.raises(BackendConnectionError):
        read_storage_trend(api, REQUEST)
    api.read.return_value = {"data": []}
    assert read_storage_trend(api, REQUEST)["value"] == []


def test_storage_day_cli_discovery_retains_read_only_contract():
    help_text = subprocess.run([sys.executable, "-m", "maxc_cli", "storage", "trend", "--help"],
                               check=True, text=True, capture_output=True).stdout
    assert "maxc storage trend --scope principal --date " in help_text
    assert "TIMEZONE" in help_text
    manifest = subprocess.run([sys.executable, "-m", "maxc_cli", "agent", "manifest", "--command",
                               "storage.trend", "--json"], check=True, text=True, capture_output=True)
    command, = json.loads(manifest.stdout)["data"]["commands"]
    assert [e["kind"] for e in command["effects"] if e["scope"] == "remote"] == ["read"]
