"""Named plan edits need a verified snapshot. JSON writes stay exact."""

import json
import os
import subprocess
import sys
from io import StringIO
from pathlib import Path
from unittest.mock import Mock

import pytest

from maxc_cli.cli import build_parser, run
from maxc_cli.exceptions import BackendConnectionError, ValidationError
from maxc_cli.models import Envelope
from maxc_cli.workflows import operation_writes as writes

pytestmark = pytest.mark.unit


def allocation(nickname, identifier, **extra):
    return {
        "nickName": nickname, "name": "internal_" + nickname, "type": "FUXI_OFFLINE",
        "id": identifier, "version": "7", "status": "ON", "cluster": "test",
        "regionId": "cn-shanghai", "creatorId": "not-for-writing",
        "parameter": {"minCU": 2, "maxCU": 10, "adhocCU": 0, "elasticMinCU": 0, "elasticMaxCU": 3,
                      "schedulerType": "FIFO", "sourceOnly": "ignore"},
        "billingPolicy": {"billingMethod": "subscription", "odpsSpecCode": "standard", "internal": 1},
        **extra,
    }


@pytest.fixture(scope="module")
def parser():
    return build_parser()


@pytest.fixture
def api(monkeypatch):
    source = Mock(region="cn-shanghai")
    children = [allocation("first", "21", parentId="20"), allocation("etl", "22", parentId="20")]
    root = allocation("analytics", "20", subQuotaInfoList=children)
    source.maxcompute.return_value = ({"name": "Default", "quota": root}, {"requestId": "read"})
    source._request.return_value = {"requestId": "write", "data": "success"}
    source.provenance.return_value = {"requestId": "write"}
    monkeypatch.setattr(writes, "OperationSources", lambda _: source)
    return source


def submit(parser, verb, *flags):
    args = parser.parse_args(["quota", "plan", verb, *flags, "--allow-write", "--json"])
    app = Mock()
    app.ops_write.side_effect = lambda cmd, req: Envelope(
        command=cmd, status="success", data=writes.run_ops_write(app.backend, cmd, req)
    )
    args.handler(app, args, StringIO())


BASE = ("--quota", "analytics", "--plan", "night")


@pytest.mark.parametrize(("verb", "base", "method", "suffix"), [
    ("create", "Default", "POST", ""), ("update", "night", "PUT", "/night"),
])
def test_plan_uses_the_exact_snapshot_without_activation(parser, api, verb, base, method, suffix):
    source = api.maxcompute.return_value[0]
    source["name"] = base
    submit(parser, verb, *BASE, "--version", "7", "--min-cu", "0", "--child", "etl", "FUXI_OFFLINE", "1", "6")
    route = "/api/v1/quotas/analytics/plans"
    api.maxcompute.assert_called_once_with("GetQuotaPlan", route + "/" + base)
    args, kwargs = api._request.call_args
    assert api._request.call_count == 1
    assert args == (("Create" if verb == "create" else "Update") + "QuotaPlan", route + suffix)
    assert kwargs["method"] == method and kwargs["write"] is True
    body = json.loads(kwargs["body"])
    assert body["name"] == "night"
    parent = body["quota"]
    first, etl = parent["subQuotaInfoList"]
    assert [first["nickName"], etl["nickName"]] == ["first", "etl"]
    assert first["parameter"]["minCU"] == 2 and first["parameter"]["maxCU"] == 10
    assert etl["parameter"]["minCU"] == 1 and etl["parameter"]["maxCU"] == 6
    assert parent["parameter"]["minCU"] == 0 and parent["parameter"]["maxCU"] == 10
    assert etl["parentId"] == first["parentId"] == parent["id"] == "20"
    for item, identifier in ((parent, "20"), (first, "21"), (etl, "22")):
        assert item["id"] == identifier and item["version"] == "7"
        assert item["cluster"] == "test" and item["name"] == "internal_" + item["nickName"]
        assert item["status"] == "ON" and item["type"] == "FUXI_OFFLINE"
        assert item["parameter"]["adhocCU"] == item["parameter"]["elasticMinCU"] == 0
        assert item["parameter"]["elasticMaxCU"] == 3 and item["parameter"]["schedulerType"] == "FIFO"
        assert item["billingPolicy"] == {"billingMethod": "subscription", "odpsSpecCode": "standard"}
        assert "creatorId" not in item and "sourceOnly" not in item["parameter"]
    assert source["quota"]["parameter"]["minCU"] == 2


@pytest.mark.parametrize("flags", [
    ("--quota-id", "99"), ("--version", "8"), ("--quota-type", "FUXI_ONLINE"),
    ("--child", "other", "FUXI_OFFLINE", "0", "10"), ("--child", "etl", "FUXI_ONLINE", "0", "10"),
    ("--min-cu", "11"),
])
def test_rejects_conflicting_or_unknown_targets_before_write(parser, api, flags):
    with pytest.raises(ValidationError):
        submit(parser, "create", *BASE, *flags)
    api._request.assert_not_called()


@pytest.mark.parametrize("fault", ["plan", "parent", "region", "duplicate", "id", "foreign", "partial", "missing"])
def test_rejects_ambiguous_snapshot(parser, api, fault):
    plan = api.maxcompute.return_value[0]
    root = plan["quota"]
    child = root["subQuotaInfoList"][1]
    if fault == "plan":
        plan["name"] = "other"
    elif fault == "parent":
        root["nickName"] = "other"
    elif fault == "region":
        root["regionId"] = "cn-hangzhou"
    elif fault == "duplicate":
        child["nickName"] = "first"
    elif fault == "id":
        child["id"] = "21"
    elif fault == "foreign":
        child["parentId"] = "another"
    elif fault == "partial":
        del child["parameter"]
    else:
        del root["subQuotaInfoList"]
    with pytest.raises(BackendConnectionError):
        submit(parser, "create", *BASE)
    api._request.assert_not_called()


def test_bad_flags_and_missing_opt_in_never_read_a_snapshot(parser, api):
    for flags in (("--min-cu", "5", "--max-cu", "1"), ("--child", "etl", "FUXI_OFFLINE", "0", "5") * 2):
        with pytest.raises(ValidationError):
            submit(parser, "create", *BASE, *flags)
    out = StringIO()
    assert run(["quota", "plan", "create", *BASE, "--json"], stdout=out, stderr=StringIO()) == 2
    assert json.loads(out.getvalue())["error"]["code"] == "WRITE_OPT_IN_REQUIRED"
    api.maxcompute.assert_not_called()
    api._request.assert_not_called()


def test_parent_only_change_keeps_all_existing_children_in_order(parser, api):
    submit(parser, "create", *BASE, "--adhoc-cu", "4")
    parent = json.loads(api._request.call_args.kwargs["body"])["quota"]
    assert parent["parameter"]["adhocCU"] == 4
    assert [(child["nickName"], child["parameter"]["adhocCU"]) for child in parent["subQuotaInfoList"]] == [
        ("first", 0), ("etl", 0)
    ]


def test_failed_snapshot_read_is_not_retried_as_a_partial_write(parser, api):
    api.maxcompute.side_effect = BackendConnectionError("Plan read failed")
    with pytest.raises(BackendConnectionError, match="Plan read failed"):
        submit(parser, "create", *BASE)
    api.maxcompute.assert_called_once()
    api._request.assert_not_called()


@pytest.mark.parametrize("verb", ["create", "update"])
@pytest.mark.parametrize("flag", ["--request-json", "--request-file"])
def test_legacy_json_request_never_reads_or_replaces_fields(parser, api, verb, flag, tmp_path):
    payload = {"quota_nickname": "analytics", "plan": {"name": "night", "quota": {"nick_name": "analytics"}}}
    if verb == "update":
        payload["plan_name"] = "night"
    path = tmp_path / "plan.json"
    path.write_text(json.dumps(payload), encoding="utf-8")
    submit(parser, verb, flag, str(path) if flag == "--request-file" else json.dumps(payload))
    api.maxcompute.assert_not_called()
    assert json.loads(api._request.call_args.kwargs["body"]) == {
        "name": "night", "quota": {"nickName": "analytics", "subQuotaInfoList": []}
    }


@pytest.mark.parametrize("verb", ["create", "update"])
def test_plan_help_documents_read_and_activation(tmp_path, verb):
    src = Path(__file__).resolve().parents[1] / "src"
    res = subprocess.run([sys.executable, "-m", "maxc_cli", "quota", "plan", verb, "-h"], cwd=tmp_path,
                         env={"HOME": str(tmp_path), "USERPROFILE": str(tmp_path), "PYTHONPATH": str(src),
                              "PATH": os.environ["PATH"], "PYTHONIOENCODING": "utf-8"},
                         capture_output=True, encoding="utf-8", check=True, timeout=30)
    assert "does not activate" in res.stdout and "quota plan get" in res.stdout
    assert "unchanged" in res.stdout and "--child" in res.stdout
