"""Read-only DataWorks code discovery and development diagnostics."""

import json
import subprocess
import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

pytestmark = pytest.mark.unit


def test_table_entry():
    proc = subprocess.run(
        [sys.executable, "-m", "maxc_cli", "dataworks", "table", "code", "--help"],
        text=True,
        capture_output=True,
    )
    assert proc.returncode == 0, proc.stderr
    assert "--table-guid" in proc.stdout


@pytest.fixture(params=["public", "internal"])
def dw(request, monkeypatch):
    from alibabacloud_tea_openapi.client import Client

    from maxc_cli import cli
    from maxc_cli.backends import dw_inspect as backend
    from maxc_cli.workflows import dw_inspect as flow

    internal = request.param == "internal"
    monkeypatch.delenv("MAXCOMPUTE_DATAWORKS_ENDPOINT", raising=False)
    if internal:
        monkeypatch.setenv("MAXCOMPUTE_DATAWORKS_ENDPOINT", "dw.internal.invalid")
    monkeypatch.setattr(backend, "time", SimpleNamespace(monotonic=lambda: 1, sleep=Mock()))
    account = SimpleNamespace(access_id="synthetic", secret_access_key="synthetic")
    conn = SimpleNamespace(project="p", region_name="cn-shanghai", openapi_account=lambda: account)
    monkeypatch.setattr(flow, "resolve_auth_connection", lambda *a, **kw: conn)
    config = SimpleNamespace(mode=request.param, default_project=None, default_schema=None)
    app = SimpleNamespace(config=config, _lazy_cache=None, log=Mock())
    calls = []
    env = "EnvType" if internal else "ProjectEnv"
    output = dict(TableGuid="odps.p.t", TaskId="42", ProjectId=17, TaskInstanceId=55)
    node = dict(
        Id=91,
        TaskId=42,
        ProjectId=17,
        Spec=json.dumps(
            {
                "kind": "Node",
                "spec": {"nodes": [{"id": "91", "script": {"content": "development"}}]},
            }
        ),
    )
    snapshot = dict(Namespace="17", ObjectId="91", Type="Deployed", Id="s1", Version=1)

    def page(key, items):
        return {key: items, "TotalCount": len(items)}

    replies = {
        "GetMetaTableOutput": {"Data": page("DataEntityList", [output])},
        "GetMetaTableProducingTasks": {"Data": [{"taskId": "42", "taskName": "test"}]},
        "GetTask": {
            "Task": {"Id": 42, "ProjectId": 17, env: "Prod", "Script": {"Content": "production"}}
        },
        "GetTaskInstance": {
            "TaskInstance": {
                "Id": 55,
                "TaskId": 42,
                "ProjectId": 17,
                env: "Prod",
                "Script": {"Content": "instance"},
            }
        },
        "ListIdeNodes" if internal else "ListNodes": {"PagingInfo": page("Nodes", [node])},
        "GetIdeNode" if internal else "GetNode": {"Node": node},
        "ListSnapshots": {"PagingInfo": page("Snapshots", [snapshot])},
    }

    def intercepted(self, options, req, runtime):
        action = options.action
        assert req.body is None
        calls.append((action, options.version, options.method, req.query))
        if action == "GetSnapshot" and action not in replies:
            return {
                "body": {
                    "Snapshot": dict(
                        snapshot, Id=req.query["Id"], Content={"Content": req.query["Id"]}
                    )
                }
            }
        return {"body": dict(replies[action], RequestId="req-1")}

    monkeypatch.setattr(Client, "call_api", intercepted)
    parser = cli.build_parser()

    def invoke(cmd):
        args = parser.parse_args(["dataworks", *cmd.split()])
        return flow.execute(app, args).data

    return SimpleNamespace(
        call=invoke,
        calls=calls,
        replies=replies,
        env=env,
        node=node,
        output=output,
        internal=internal,
        log=app.log,
        snapshot=snapshot,
    )


def test_sources(dw):
    data = dw.call("table code p.t --resolve-node")
    assert data["script"] == "production" and data["node_id"] == 91
    assert dw.calls[0][1] == ("2020-09-18" if dw.internal else "2020-05-18")
    assert dw.calls[2][1] == ("2020-09-18" if dw.internal else "2024-05-18")
    assert dw.calls[2][3] == {"Id": "42", dw.env: "Prod"}
    assert dw.call("instance code --instance-id 55")["script"] == "instance"
    assert dw.call("node code --workspace-id 17 --node-id 91")["script"] == "development"
    assert dw.call("task code --task-id 42")["script"] == "production"
    assert "development" not in str(dw.log.call_args_list)


def test_snapshots(dw):
    cmd = " --workspace-id 17 --node-id 91"
    assert dw.call("node versions" + cmd)["items"][0]["Version"] == 1
    assert dw.calls[-1][2] == ("GET" if dw.internal else "POST")
    assert dw.calls[-1][3]["Type"] == "Deployed"
    assert dw.call("node code" + cmd + " --snapshot-id s1")["script"] == "s1"
    delta = dw.call("node diff" + cmd + " --from s1 --to s2")
    assert delta["changed"] and "-s1" in delta["diff"] and "+s2" in delta["diff"]


def test_refuse_cross_scope_or_url(dw):
    from maxc_cli.exceptions import BackendConnectionError, FeatureUnavailableError

    cmd = "node code --workspace-id 17 --node-id 91 --snapshot-id s1"
    dw.replies["GetSnapshot"] = {
        "Snapshot": dict(dw.snapshot, ObjectId=1, Content={"Content": "private"})
    }
    with pytest.raises(BackendConnectionError):
        dw.call(cmd)
    dw.replies["GetSnapshot"] = {
        "Snapshot": dict(dw.snapshot, ContentUrl="https://invalid/?signature=secret")
    }
    with pytest.raises(FeatureUnavailableError) as err:
        dw.call(cmd)
    assert "secret" not in str(err.value)


def test_ambiguous_partial_empty(dw):
    page = dw.replies["GetMetaTableOutput"]["Data"]
    page.update(TotalCount=2, DataEntityList=[dw.output, dict(dw.output, TaskId="999")])
    assert len(dw.call("table code p.t")["candidates"]) == 2
    page["DataEntityList"].pop()
    assert "script" not in dw.call("table code p.t")
    page.update(TotalCount=0, DataEntityList=[])
    data = dw.call("table code p.t")
    assert ("associated_tasks" in data) == dw.internal
    assert not any(c[0] == "GetTask" for c in dw.calls)


def test_mismatch(dw):
    from maxc_cli.exceptions import BackendConnectionError, ValidationError

    with pytest.raises(ValidationError):
        dw.call("table code p.t --start-date 2026-01-01")
    assert not dw.calls
    dw.output["ProjectId"] = 444
    with pytest.raises(BackendConnectionError):
        dw.call("table code p.t")
    assert dw.calls[-1][0] == "GetTaskInstance"
    dw.replies["GetTask"]["Task"][dw.env] = "Dev"
    with pytest.raises(BackendConnectionError):
        dw.call("task code --task-id 42")


def test_diagnostics(dw):
    for cmd, action, field in [
        ("task dependencies --task-id 42 --direction up", "ListUpstreamTasks", "UpstreamTasks"),
        ("task dependencies --task-id 42 --direction down", "ListDownstreamTasks", "Tasks"),
        ("task operations --task-id 42", "ListTaskOperationLogs", "OperationLogs"),
        ("instance operations --instance-id 55", "ListTaskInstanceOperationLogs", "OperationLogs"),
        ("node dependencies --node-id 91 --workspace-id 17", "ListNodeDependencies", "Nodes"),
        ("resource list --workspace-id 17", "ListResources", "Resources"),
        ("function list --workspace-id 17", "ListFunctions", "Functions"),
        ("workflow list --workspace-id 17", "ListWorkflowDefinitions", "WorkflowDefinitions"),
        ("datasource list --workspace-id 17", "ListDataSources", "DataSources"),
        (
            "deployment list --workspace-id 17",
            "ListDeploymentPipelines" if dw.internal else "ListPipelineRuns",
            "Deployments" if dw.internal else "PipelineRuns",
        ),
    ]:
        root = "Data" if dw.internal and field == "DataSources" else "PagingInfo"
        row = dict(
            Id=91,
            ProjectId=17,
            TaskId=42,
            TaskInstanceId=55,
            Script={"Content": "private"},
            Content="private",
            Spec="private",
        )
        dw.replies[action] = {root: {field: [row], "TotalCount": 1}}
        data = dw.call(cmd)
        assert data["items"][0]["Id"] == 91 and "private" not in str(data)
    for group, kind in [
        ("workflow", "WorkflowDefinition"),
        ("resource", "Resource"),
        ("function", "Function"),
    ]:
        dw.replies["Get" + kind] = {kind: row}
        assert "private" not in str(dw.call(f"{group} get --workspace-id 17 --{group}-id 91"))


def test_large_private_file(dw, tmp_path):
    from maxc_cli.exceptions import ValidationError

    script = "-- 中文\n" + "select 1;\n" * 8192
    dw.replies["GetTask"]["Task"]["Script"]["Content"] = script
    path = tmp_path / "script.sql"
    cmd = f"task code --task-id 42 --output-file {path}"
    result = dw.call(cmd)
    assert path.read_bytes() == script.encode()
    assert "script" not in result
    if sys.platform != "win32":
        assert path.stat().st_mode & 0o077 == 0
    with pytest.raises(ValidationError):
        dw.call(cmd)
    assert path.read_bytes() == script.encode()


def test_drift_and_completion():
    from maxc_cli.workflows.dw_inspect import _scan

    api = Mock()
    api.page.side_effect = [
        ([{}] * 50, {"total": 51, "has_more": True}),
        ([{}, {}], {"total": 52, "has_more": False}),
    ]
    rows, page = _scan(api, "ListNodes", "Nodes")
    assert len(rows) == 52 and page["partial"] and page["has_more"] is None


def test_node_denial_keeps_production_code(dw):
    from maxc_cli.exceptions import PermissionDeniedError

    action = "ListIdeNodes" if dw.internal else "ListNodes"
    dw.replies[action] = {"Success": False, "ErrorCode": "Forbidden", "HttpStatusCode": 403}
    result = dw.call("table code p.t --resolve-node")
    assert result["script"] == "production" and "node_id" not in result
    assert result["node_error"]["code"] == PermissionDeniedError.error_code
    assert result["node_error"]["context"]["sourceCode"] == "Forbidden"


def test_latest_only_among_same_producer(dw):
    dw.output["EndTime"] = "2026-9-2 01:00:00"
    page = dw.replies["GetMetaTableOutput"]["Data"]
    page.update(
        TotalCount=2,
        DataEntityList=[
            dict(dw.output, TaskInstanceId=54),
            dict(dw.output, EndTime="2026-10-1 01:00:00"),
        ],
    )
    assert (
        dw.call("table code p.t --start-date 2026-09-01 --end-date 2026-10-02")["instance_id"] == 55
    )


def test_public_default_schema_echo_is_narrow(dw):
    from maxc_cli.exceptions import BackendConnectionError

    if not dw.internal:
        data = dw.call("table code --table-guid odps.p.default.t")
        assert data["table_guid"] == "odps.p.default.t" and data["script"] == "production"
        assert dw.calls[0][-1]["TableGuid"] == "odps.p.default.t"
    for guid in ("odps.p.other.t", "odps.q.default.t", "odps.p.default.x"):
        with pytest.raises(BackendConnectionError):
            dw.call("table code --table-guid " + guid)


def test_numeric_text_and_server_paging(dw):
    verb = "ListIdeNodes" if dw.internal else "ListNodes"
    dw.replies[verb]["PagingInfo"]["TotalCount"] = "1"
    assert dw.call("table code p.t --resolve-node")["node_id"] == 91
    dw.replies["ListNodeDependencies"] = {
        "PagingInfo": {"PageSize": "20", "PageNumber": "1", "TotalCount": "1", "Nodes": [dw.node]}
    }
    data = dw.call("node dependencies --workspace-id 17 --node-id 91")
    assert data["pagination"]["limit"] == 20 and data["pagination"]["has_more"] is False


def test_empty_collection_needs_zero_count(dw):
    from maxc_cli.exceptions import BackendConnectionError

    page = {"PageNumber": 1, "PageSize": 10, "TotalCount": 0}
    dw.replies["ListTaskInstanceOperationLogs"] = {"PagingInfo": page}
    assert dw.call("instance operations --instance-id 55")["items"] == []
    page["TotalCount"] = 1
    with pytest.raises(BackendConnectionError):
        dw.call("instance operations --instance-id 55")


def test_shared_datasource_strict_scope(dw):
    from maxc_cli.exceptions import BackendConnectionError

    key = "Data" if dw.internal else "PagingInfo"
    row = {"Id": 1, "ProjectId": 21, "Shared": True, "Content": "sensitive"}
    dw.replies["ListDataSources"] = {key: {"TotalCount": 1, "DataSources": [row]}}
    if dw.internal:
        assert dw.call("datasource list --workspace-id 17")["items"] == [
            {"Id": 1, "ProjectId": 21, "Shared": True}
        ]
    for invalid in (False, 1, "true"):
        row["Shared"] = invalid
        with pytest.raises(BackendConnectionError):
            dw.call("datasource list --workspace-id 17")


def test_explicit_node_skips_bounded_listing_and_must_match(dw):
    from maxc_cli.exceptions import BackendConnectionError

    data = dw.call("table code p.t --task-id 42 --node-id 91")
    assert data["node_id"] == 91
    assert not any(a.startswith("List") for a, *_ in dw.calls)
    dw.node["TaskId"] = 88
    with pytest.raises(BackendConnectionError) as error:
        dw.call("table code p.t --task-id 42 --node-id 91")
    assert error.value.context["requestId"] == "req-1"


def test_ambiguous_node_stays_unselected_on_partial_scan(dw):
    action = "ListIdeNodes" if dw.internal else "ListNodes"
    dw.replies[action]["PagingInfo"]["TotalCount"] = "2295"
    result = dw.call("table code p.t --resolve-node")
    assert result["node_candidates"] == [91] and "node_id" not in result
    assert result["node_pagination"]["partial"]
    assert dw.calls[-1][3]["PageSize"] == ("20" if dw.internal else "50")
