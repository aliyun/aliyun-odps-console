"""Read-only DataWorks catalog commands, without a live service."""
import json
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from maxc_cli.auth.providers import ResolvedAuthConnection, SimpleTempCredential
from maxc_cli.backends.dataworks import DataWorksOpenAPI
from maxc_cli.contracts.dataworks import DataWorksQuery
from maxc_cli.exceptions import (
    BackendConnectionError,
    FeatureUnavailableError,
    PermissionDeniedError,
    ValidationError,
)
from maxc_cli.workflows import dataworks

pytestmark = pytest.mark.unit


def run_cli(tmp_path, *args):
    env = {"HOME": str(tmp_path), "USERPROFILE": str(tmp_path),
           "PATH": os.environ["PATH"], "PYTHONIOENCODING": "utf-8",
           "PYTHONPATH": str(Path(__file__).resolve().parents[1] / "src")}
    result = subprocess.run([sys.executable, "-m", "maxc_cli", *args], cwd=tmp_path, env=env,
                            capture_output=True, encoding="utf-8", timeout=20)
    assert result.returncode == 0, (result.stdout, result.stderr)
    assert not result.stderr
    return result.stdout


@pytest.mark.parametrize("leaf", ["lineage", "outputs"])
def test_cli_contract_without_credentials(tmp_path, leaf):
    help_text = run_cli(tmp_path, "catalog", "table", leaf, "--help")
    assert "DataWorks" in help_text and "--cursor" in help_text and "--table-guid" in help_text
    name = "catalog.table." + leaf
    doc = json.loads(run_cli(tmp_path, "agent", "manifest", "--command", name, "--json"))
    entry, = doc["data"]["commands"]
    assert entry["command"] == name
    assert [(effect["scope"], effect["kind"], effect["target"]) for effect in entry["effects"]] == [
        ("remote", "read", "dataworks_table_" + leaf),
        ("local", "append", "audit_log"),
    ]


GUID = "odps.demo.events"
SCOPE = dict(table="events", project=None, guid=None, limit=1, cursor=None)
DATES = dict(start="2026-12-14", end="2026-12-15", task_id=None)


@pytest.fixture
def scenario(monkeypatch):
    monkeypatch.delenv("MAXCOMPUTE_DATAWORKS_ENDPOINT", raising=False)
    connection = SimpleNamespace(project="demo", region_name="cn-shanghai", openapi_account=Mock())
    monkeypatch.setattr(dataworks, "resolve_auth_connection", lambda *a, **kw: connection)
    app = SimpleNamespace(config=SimpleNamespace(mode="public", default_project="demo", default_schema=None),
                          _lazy_cache=None, log=Mock())
    request = Mock()
    monkeypatch.setattr(DataWorksOpenAPI, "request", request)
    return app, request


def test_scope_bound_lineage_continuation(scenario, monkeypatch):
    app, request = scenario
    request.return_value = {"Data": {"HasNext": True, "NextPrimaryKey": "opaque+/=", "DataEntityList": [
        {"TableGuid": "odps.demo.raw", "TableName": "raw"}]}}
    first = dataworks.table_lineage(app, direction="up", **SCOPE)
    next_args = dict(SCOPE, cursor=first.data["pagination"]["next_cursor"])
    assert first.data["tables"][0]["table_name"] == "raw"
    for change in ({"direction": "down"}, {"table": "other"}, {"project": "other"}, {"limit": 3}):
        with pytest.raises(ValidationError):
            dataworks.table_lineage(app, **dict(next_args, direction="up") | change)
    with pytest.raises(ValidationError):
        dataworks.table_outputs(app, **DATES, **next_args)
    assert request.call_count == 1
    repeated = dataworks.table_lineage(app, direction="up", **next_args)
    assert request.call_args.kwargs["query"]["NextPrimaryKey"] == "opaque+/="
    assert repeated.data["pagination"]["next_cursor"] is None and repeated.agent_hints.warnings
    app.config.mode = "internal"
    with pytest.raises(FeatureUnavailableError):
        dataworks.table_lineage(app, direction="up", **SCOPE)
    monkeypatch.setenv("MAXCOMPUTE_DATAWORKS_ENDPOINT", "dw-fixture.invalid")
    with pytest.raises(ValidationError):
        dataworks.table_lineage(app, direction="up", **next_args)
    assert request.call_count == 2


@pytest.mark.parametrize("extra", [{}, {"HasNext": True}, {"HasNext": "false"}])
def test_lineage_incomplete_is_not_a_verified_empty_page(scenario, extra):
    app, request = scenario
    request.return_value = {"Data": {"DataEntityList": [], **extra}}
    result = dataworks.table_lineage(app, direction="down", **SCOPE)
    assert result.data["pagination"]["has_more"] is not False
    assert result.agent_hints.warnings


@pytest.mark.parametrize("change", [
    {"limit": 101}, {"table": None}, {"table": "another.events"}, {"table": "demo.s.events"},
    {"guid": GUID}, {"table": None, "guid": "odps.demo.events", "project": "other"},
    {"table": None, "guid": "emr.cluster.db.table"}, {"cursor": "not-a-cursor"},
])
def test_reject_invalid_scope_before_request(scenario, change):
    app, request = scenario
    with pytest.raises(ValidationError):
        dataworks.table_lineage(app, direction="up", **(SCOPE | change))
    request.assert_not_called()


def test_schema_requires_verified_guid(scenario):
    app, request = scenario
    app.config.default_schema = "sales"
    with pytest.raises(ValidationError):
        dataworks.table_lineage(app, direction="up", **SCOPE)
    request.return_value = {"Data": {"HasNext": False, "DataEntityList": []}}
    result = dataworks.table_lineage(app, direction="up", **dict(SCOPE, table=None, guid="odps.demo.sales.events"))
    assert result.data["table_guid"] == "odps.demo.sales.events"
    assert request.call_count == 1


def test_output_scoped_paging_and_task_id(scenario):
    app, request = scenario
    record = {"TableGuid": GUID, "TaskId": "0042", "TaskInstanceId": 71}
    page = {"PageNumber": 1, "PageSize": 1, "TotalCount": 2, "DataEntityList": [record]}
    request.return_value = {"Data": page}
    args = dict(DATES, task_id="0042", **SCOPE)
    result = dataworks.table_outputs(app, **args)
    assert request.call_args.kwargs["query"]["TaskId"] == "0042"
    assert result.data["outputs"][0]["dw_task_instance_id"] == 71
    args["cursor"] = result.data["pagination"]["next_cursor"]
    for change in ({"start": "2026-12-13"}, {"task_id": None}, {"end": "2026-12-16"}):
        with pytest.raises(ValidationError):
            dataworks.table_outputs(app, **(args | change))
    with pytest.raises(BackendConnectionError):
        dataworks.table_outputs(app, **args)  # server echoed page one
    assert request.call_args.kwargs["query"]["PageNumber"] == 2
    page.update(PageNumber=2, DataEntityList=[])
    partial = dataworks.table_outputs(app, **args)
    assert partial.agent_hints.warnings and partial.data["pagination"]["next_cursor"] is None
    page["DataEntityList"] = [record]
    assert dataworks.table_outputs(app, **args).data["pagination"]["has_more"] is False
    record["TableGuid"] = "odps.demo.wrong"
    with pytest.raises(BackendConnectionError):
        dataworks.table_outputs(app, **args)


@pytest.mark.parametrize("start", ["2026-12-16", "2026-02-29", "20261214", "yesterday"])
def test_outputs_date_validation_sends_nothing(scenario, start):
    app, request = scenario
    with pytest.raises(ValidationError):
        dataworks.table_outputs(app, **dict(DATES, start=start), **SCOPE)
    request.assert_not_called()


def test_credentials_from_external_provider_are_resolved_once():
    provider = Mock()
    provider.get_credential.return_value = SimpleTempCredential("fixture", "fixture", "fixture-session")
    resolved = SimpleNamespace(provider="external", account=SimpleNamespace(provider=provider))
    account = ResolvedAuthConnection.openapi_account(resolved)
    assert account.sts_token == "fixture-session"
    provider.get_credential.assert_called_once_with()


def test_http_200_denial_preserves_request_id_and_code_without_secrets(monkeypatch):
    from alibabacloud_tea_openapi.client import Client

    account = SimpleNamespace(access_id="fixture", secret_access_key="fixture")
    connection = SimpleNamespace(region_name="cn-hangzhou", openapi_account=lambda: account)
    monkeypatch.delenv("MAXCOMPUTE_DATAWORKS_ENDPOINT", raising=False)
    api = DataWorksOpenAPI(connection, internal=False)
    body = {"RequestId": "request-42", "Success": False, "ErrorCode": "9990030001",
            "ErrorMessage": "ResourceNotAuthorized.Api"}
    dispatch = Mock(return_value={"body": body})
    monkeypatch.setattr(Client, "call_api", dispatch)
    with pytest.raises(PermissionDeniedError) as denied:
        api.read_page("GetMetaTableOutput", {})
    context = denied.value.context
    assert context["sourceCode"] == "9990030001" and context["requestId"] == "request-42"
    assert context["sourceMessage"] == "ResourceNotAuthorized.Api"
    body.update(HttpStatusCode=403, ErrorMessage="Bearer confidential")
    with pytest.raises(PermissionDeniedError) as rejected:
        api.read_page("GetMetaTableOutput", {})
    assert "confidential" not in str(rejected.value.to_payload())
    dispatch.return_value = {"body": {"Success": True, "Data": {}}}
    with pytest.raises(BackendConnectionError):
        api.read_page("GetMetaTableLineage", {})


DW_COMMANDS = [
    "catalog.column.lineage", "dataworks.workspace.list", "dataworks.workspace.get",
    "dataworks.task.list", "dataworks.instance.list", "dataworks.instance.get",
    "dataworks.instance.dependencies", "dataworks.quality.scans", "dataworks.quality.runs",
    "dataworks.quality.get",
]


def test_dataworks_read_commands_in_installed_manifest(tmp_path):
    entries = json.loads(run_cli(tmp_path, "agent", "manifest", "--json"))["data"]["commands"]
    commands = {c["command"]: c for c in entries}
    assert set(DW_COMMANDS) <= commands.keys()
    for name in DW_COMMANDS:
        effects = commands[name]["effects"]
        assert [(e["scope"], e["kind"]) for e in effects] == [("remote", "read"), ("local", "append")]
        assert effects[0]["target"].startswith("dataworks_")


def test_dataworks_help_without_network(tmp_path):
    assert "--member-id" in run_cli(tmp_path, "dataworks", "workspace", "list", "--help")
    assert "--column-guid" in run_cli(tmp_path, "catalog", "column", "lineage", "--help")


@pytest.mark.parametrize("mode,options", [
    ("public", {}), ("public", {"member_id": "WB001"}), ("public", {"tenant": True, "member_id": "007"}),
    ("internal", {"tenant": True}), ("internal", {"member_id": " "}), ("internal", {"member_id": "123/456"}),
])
def test_no_implicit_workspace_scope(scenario, mode, options):
    app, request = scenario
    app.config.mode = mode
    with pytest.raises(ValidationError):
        dataworks.dataworks_read(app, "dataworks.workspace.list", DataWorksQuery(**options))
    request.assert_not_called()


def test_workspace_list_binds_member_and_rejects_cross_scope(scenario, monkeypatch):
    app, request = scenario
    app.config.mode = "internal"
    monkeypatch.setenv("MAXCOMPUTE_DATAWORKS_ENDPOINT", "dw-fixture.invalid")
    request.return_value = {"Data": {"PageNumber": 1, "PageSize": "1", "TotalCount": "2", "Projects": [
        {"ProjectId": 5, "ProjectName": "my_proj", "Appkey": "hidden"}]}}
    result = dataworks.dataworks_read(app, "dataworks.workspace.list", DataWorksQuery(member_id="WB001", limit=1))
    assert request.call_args.kwargs["query"] == {"MemberBaseId": "WB001", "PageNumber": 1, "PageSize": 1}
    assert result.data["scope"] == "member" and result.data["workspaces"][0]["identifier"] == "my_proj"
    assert "hidden" not in str(result.data)
    cursor = result.data["pagination"]["next_cursor"]
    assert cursor
    with pytest.raises(ValidationError):
        dataworks.dataworks_read(app, "dataworks.workspace.list", DataWorksQuery(member_id="WB002", limit=1, cursor=cursor))
    assert request.call_count == 1


@pytest.mark.parametrize("mode,env_key,version", [
    ("public", "ProjectEnv", "2024-05-18"), ("internal", "EnvType", "2020-09-18"),
])
def test_instance_scope_and_wire_contract(scenario, monkeypatch, mode, env_key, version):
    app, request = scenario
    app.config.mode = mode
    if mode == "internal":
        monkeypatch.setenv("MAXCOMPUTE_DATAWORKS_ENDPOINT", "dw-fixture.invalid")
    row = {"Id": 1001, "TaskId": 42, "ProjectId": 17, "Status": "Failure", env_key: "Prod",
           "Bizdate": 1797264000000, "ScriptParameters": "hidden"}
    request.return_value = {"PagingInfo": {"TaskInstances": [row], "PageNumber": 1, "PageSize": 1, "TotalCount": 2}}
    opts = dict(workspace_id=17, env="Prod", biz_date="2026-12-15", task_id=42, status="Failure", limit=1)
    result = dataworks.dataworks_read(app, "dataworks.instance.list", DataWorksQuery(**opts))
    args = request.call_args.kwargs
    assert args["method"] == "POST" and args["query"] is None and not args["write"]
    assert args["body"] == {"ProjectId": 17, "TaskId": 42, "Status": "Failure", env_key: "Prod",
                            "Bizdate": 1797264000000, "PageNumber": 1, "PageSize": 1}
    assert result.data["source"]["version"] == version and "hidden" not in str(result.data)
    cursor = result.data["pagination"]["next_cursor"]
    for change in ({"biz_date": "2026-12-16"}, {"workspace_id": 18}, {"env": "Dev"}, {"status": "Success"}):
        with pytest.raises(ValidationError):
            dataworks.dataworks_read(app, "dataworks.instance.list", DataWorksQuery(**(opts | change), cursor=cursor))
    assert request.call_count == 1
    for key, value in (("ProjectId", 99), (env_key, "Dev"), ("TaskId", 99), ("Status", "Success"), ("Bizdate", 1)):
        prior, row[key] = row[key], value
        with pytest.raises(BackendConnectionError):
            dataworks.dataworks_read(app, "dataworks.instance.list", DataWorksQuery(**opts))
        row[key] = prior


def test_quality_safe_projection_and_empty_results(scenario):
    app, request = scenario
    request.return_value = {"PageInfo": {"DataQualityScans": [], "TotalCount": 0}}
    result = dataworks.dataworks_read(app, "dataworks.quality.scans", DataWorksQuery(workspace_id=17))
    assert result.data["scans"] == [] and result.data["pagination"]["has_more"] is False
    request.return_value = {"PageInfo": {"TotalCount": 0}}
    with pytest.raises(BackendConnectionError):
        dataworks.dataworks_read(app, "dataworks.quality.scans", DataWorksQuery(workspace_id=17))
    run = {"Id": 7, "Status": "Fail", "Scan": {"ProjectId": 17, "Id": 9, "Spec": "hidden"},
           "Results": [{"Status": "Fail", "Sample": "hidden", "Details": "hidden"}]}
    request.return_value = {"DataQualityScanRun": run}
    result = dataworks.dataworks_read(app, "dataworks.quality.get", DataWorksQuery(run_id=7))
    assert result.data["run"]["rule_statuses"] == ["Fail"] and "hidden" not in str(result.data)
    with pytest.raises(BackendConnectionError):
        dataworks.dataworks_read(app, "dataworks.quality.get", DataWorksQuery(run_id=8))


def test_column_page_number_and_truncation(scenario):
    app, request = scenario
    page = {"PageNum": 1, "PageSize": 1, "TotalCount": 2, "DataEntityList": [{"ColumnGuid": "odps.demo.raw.1"}]}
    request.return_value = {"Data": page}
    params = dict(column_guid="odps.demo.s.events.id", direction="up", limit=1)
    result = dataworks.dataworks_read(app, "dataworks.column-lineage", DataWorksQuery(**params))
    assert result.data["columns"][0]["column_guid"] == "odps.demo.raw.1"
    assert result.data["source"]["version"] == "2020-05-18"
    cursor = result.data["pagination"]["next_cursor"]
    assert cursor
    with pytest.raises(BackendConnectionError):
        dataworks.dataworks_read(app, "dataworks.column-lineage", DataWorksQuery(**params, cursor=cursor))
    assert request.call_args.kwargs["query"]["PageNum"] == 2
    page.update(PageNum=2, DataEntityList=[])
    last = dataworks.dataworks_read(app, "dataworks.column-lineage", DataWorksQuery(**params, cursor=cursor))
    assert last.agent_hints.warnings and last.data["pagination"]["next_cursor"] is None


@pytest.mark.parametrize("command,options", [
    ("dataworks.column-lineage", {"column_guid": "odps.demo.events", "direction": "up"}),
    ("dataworks.column-lineage", {"column_guid": "odps.demo.events.id /", "direction": "up"}),
    ("dataworks.instance.list", {"workspace_id": 17, "biz_date": "2026-02-29", "env": "Prod"}),
    ("dataworks.quality.scans", {"workspace_id": 17, "table": "   "}),
    ("dataworks.quality.runs", {"workspace_id": 17, "limit": 101}),
])
def test_invalid_filters_do_not_widen_query(scenario, command, options):
    app, request = scenario
    with pytest.raises(ValidationError):
        dataworks.dataworks_read(app, command, DataWorksQuery(**options))
    request.assert_not_called()


@pytest.mark.parametrize("recurrence", ["RealtimeDeprecated", "Normal", None])
@pytest.mark.parametrize("operation", ["get", "list"])
def test_expired_instance_is_not_execution_evidence(scenario, recurrence, operation):
    app, request = scenario
    row = {"Id": 1001, "TaskId": 42, "ProjectId": 17, "Status": "Success", "ProjectEnv": "Prod",
           "Bizdate": 1797264000000, "TriggerRecurrence": recurrence}
    if operation == "get":
        request.return_value = {"TaskInstance": row}
        opts = DataWorksQuery(instance_id=1001)
    else:
        request.return_value = {"PagingInfo": {"TaskInstances": [row], "PageNumber": 1,
                                               "PageSize": 1, "TotalCount": 1}}
        opts = DataWorksQuery(workspace_id=17, env="Prod", biz_date="2026-12-15", task_id=42, limit=1)
    result = dataworks.dataworks_read(app, "dataworks.instance." + operation, opts)
    data = result.data["instance"] if operation == "get" else result.data["instances"][0]
    assert data["status"] == "Success" and data.get("trigger_recurrence") == recurrence
    assert any("RealtimeDeprecated" in w and "1001" in w for w in result.agent_hints.warnings) == (
        recurrence == "RealtimeDeprecated"
    )


def test_public_output_accepts_only_default_schema_elision(scenario):
    app, request = scenario
    record = {"TableGuid": GUID, "TaskId": "42", "TaskInstanceId": 71}
    request.return_value = {
        "Data": {"PageNumber": 1, "PageSize": 1, "TotalCount": 1, "DataEntityList": [record]}
    }
    opts = dict(SCOPE, table=None, guid="odps.demo.default.events")
    result = dataworks.table_outputs(app, **DATES, **opts)
    assert result.data["table_guid"] == opts["guid"]
    assert request.call_args.kwargs["query"]["TableGuid"] == opts["guid"]
    with pytest.raises(BackendConnectionError):
        dataworks.table_outputs(app, **DATES, **dict(opts, guid="odps.demo.sales.events"))


@pytest.mark.parametrize("action", ["lineage", "outputs"])
def test_dataworks_qualified_name_overrides_only_implicit_project(scenario, action):
    app, request = scenario
    request.return_value = {
        "Data": {
            "PageNumber": 1,
            "PageSize": 1,
            "TotalCount": 0,
            "HasNext": False,
            "DataEntityList": [],
        }
    }
    read = getattr(dataworks, "table_" + action)
    options = dict(SCOPE, table="another.events", command="dataworks.table." + action)
    options.update(DATES if action == "outputs" else {"direction": "up"})
    with pytest.raises(ValidationError):
        read(app, **dict(options, project="demo"))
    request.assert_not_called()
    assert read(app, **options).data["table_guid"] == "odps.another.events"
    assert request.call_args.kwargs["query"]["TableGuid"] == "odps.another.events"
