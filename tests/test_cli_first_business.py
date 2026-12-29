"""Regression tests for CLI-first source identity, request shape and evidence."""

import errno
import json
import shlex
from io import StringIO
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from maxc_cli.auth.settings import ODPS_ENV_ALIASES
from maxc_cli.backends.catalog.search import CatalogMixin
from maxc_cli.backends.fe.meta import MetaMixin
from maxc_cli.backends.fe.query import QueryMixin
from maxc_cli.cli import _command_manifest, _handle_job_logview_save, build_parser, run
from maxc_cli.commands.layout import public_name
from maxc_cli.contracts.pagination import source_cursor
from maxc_cli.exceptions import (
    BackendConnectionError,
    FeatureUnavailableError,
    NotFoundError,
    PermissionDeniedError,
    ValidationError,
)
from maxc_cli.models import Envelope
from maxc_cli.state.cache import LocalCache
from maxc_cli.workflows.operation_sources import OperationSources
from maxc_cli.workflows.operations import OperationWorkflows

pytestmark = pytest.mark.unit


def catalog_backend(tmp_path, responses, principal="123456:member"):
    backend = CatalogMixin()
    backend._cache = LocalCache(tmp_path)
    backend.whoami_info = Mock(return_value=({
        "semantic_namespace": "123456", "principal_id": principal,
    }, []))
    backend.semantic_endpoint = Mock(return_value="https://catalog.example.test/api")
    backend._account_catalog_request = Mock(side_effect=responses)
    return backend


@pytest.mark.parametrize("pre_prefix", ("maxcompute-pre", "maxcompute-vpc-pre"))
@pytest.mark.parametrize("endpoint_env", ("MAXCOMPUTE_OPENAPI_ENDPOINT", "MAXC_OPS_MAXCOMPUTE_ENDPOINT"))
def test_ops_uses_the_explicit_pop_host(monkeypatch, pre_prefix, endpoint_env):
    backend = SimpleNamespace(
        settings={"region_name": "cn-shanghai"},
        client=SimpleNamespace(account=SimpleNamespace(access_id="fixture", secret_access_key="fixture")),
    )
    sdk = Mock()
    sdk.return_value.call_api.return_value = {"body": {"data": {"count": 1}}}
    monkeypatch.setattr("alibabacloud_tea_openapi.client.Client", sdk)
    monkeypatch.delenv("MAXCOMPUTE_OPENAPI_ENDPOINT", raising=False)
    monkeypatch.delenv("MAXC_OPS_MAXCOMPUTE_ENDPOINT", raising=False)
    if endpoint_env == "MAXCOMPUTE_OPENAPI_ENDPOINT":
        monkeypatch.setenv("MAXC_OPS_MAXCOMPUTE_ENDPOINT", "maxcompute-pre.cn-hangzhou.aliyuncs.com")
    monkeypatch.setenv(endpoint_env, f"{pre_prefix}.cn-shanghai.aliyuncs.com")
    api = OperationSources(backend)
    assert api.read("GetJobCount", "/api/v1/jobs/count")["data"] == {"count": 1}
    assert sdk.call_args.args[0].endpoint == f"{pre_prefix}.cn-shanghai.aliyuncs.com"
    monkeypatch.setenv(endpoint_env, f"{pre_prefix}.cn-hangzhou.aliyuncs.com")
    assert api.read("GetJobCount", "/api/v1/jobs/count")["data"] == {"count": 1}
    assert sdk.call_args.args[0].endpoint == f"{pre_prefix}.cn-hangzhou.aliyuncs.com"
    assert sdk.call_count == 2


@pytest.mark.parametrize("supports_links,matching_queue", [(True, True), (False, True), (True, False)])
def test_logview_save_keeps_the_original_attachment_and_source(monkeypatch, tmp_path, supports_links, matching_queue):
    if not supports_links:
        monkeypatch.setattr("maxc_cli.cli.os.link", Mock(side_effect=OSError(errno.ENOTSUP, "hard links unavailable")))
    backend = SimpleNamespace(
        settings={"region_name": "cn-shanghai"},
        client=SimpleNamespace(account=SimpleNamespace(access_id="fixture", secret_access_key="fixture")),
    )
    client = Mock()
    instance = "20261203012345678fixture"
    raw = json.dumps({
        "version": "2", "basicModel": {"id": instance, "projectName": "fix_project", "regionId": "cn-shanghai"},
        "extraInfoModel": {"queueingInfo": {"properties": {"members": {
            "instanceId": {"value": instance if matching_queue else "other"},
            "taskStartTime": {"value": "1796236371000"}, "fuxiFirstResAssignTime": {"value": 1796236382000},
            "queueLength": {"value": 0}, "waitPos": None, "executorHost": "private",
        }}}},
    }).encode()
    client.return_value.call_api.return_value = {
        "body": raw, "statusCode": 200, "headers": {
            "Content-Type": "application/octet-stream",
            "content-disposition": "attachment;filename=logview.json",
            "X-Acs-Request-Id": "fixture-receipt",
        },
    }
    monkeypatch.setattr("alibabacloud_tea_openapi.client.Client", client)
    api = OperationSources(backend)
    app = SimpleNamespace(job_logview_attachment=api.save_logview, log=Mock())
    target = tmp_path / "offline.json"
    args = build_parser().parse_args(
        ["job", "logview", "save", instance, "--project", "fix_project", "--output", str(target), "--json"]
    )
    output = StringIO()
    _handle_job_logview_save(app, args, output)
    assert target.read_bytes() == raw
    params, _, runtime = client.return_value.call_api.call_args.args
    assert (params.action, params.pathname, params.body_type) == (
        "SaveLogview", f"/api/v1/inner/logview/project/fix_project/instance/{instance}/save", "binary",
    )
    assert runtime.autoretry is False
    receipt = json.loads(output.getvalue())
    assert receipt["data"]["source"]["requestId"] == "fixture-receipt"
    assert receipt["data"]["bytes"] == len(raw)
    if matching_queue:
        assert receipt["data"]["queueing"] == {
            "source": "extraInfoModel.queueingInfo.properties", "taskStartTime": "1796236371000",
            "fuxiFirstResAssignTime": 1796236382000, "queueLength": 0,
        }
    else:
        assert "queueing" not in receipt["data"]
    with pytest.raises(ValidationError, match="already exists"):
        _handle_job_logview_save(app, args, StringIO())
    assert client.return_value.call_api.call_count == 1
    client.return_value.call_api.return_value["body"] = b'{"errorCode":"AccessDenied"}'
    with pytest.raises(BackendConnectionError, match="did not match"):
        api.save_logview("fix_project", instance)


def test_logview_source_xml_uses_the_authorized_instance_entity_for_missing_matrix(monkeypatch, tmp_path):
    backend = OperationWorkflows()
    backend.settings = {"region_name": "cn-shanghai"}
    api = OperationSources(backend)
    raw = '<job id="中文">\n</job>\n'.encode()
    api.read = Mock(side_effect=[
        {"data": "sql", "requestId": "parser"},
        {"data": {"result": 103002}, "requestId": "missing-matrix"},
        {"data": {"sourcexml": raw.decode(), "script": "SELECT 1"}, "requestId": "entity"},
    ])
    monkeypatch.setattr("maxc_cli.workflows.operations.OperationSources", lambda *_: api)
    app = SimpleNamespace(job_logview_detail_attachment=backend.save_logview_detail, log=Mock())
    target = tmp_path / "source.xml"
    args = build_parser().parse_args(
        ["job", "logview", "save", "fixture", "--project", "fix_project", "--kind", "source-xml", "--output", str(target), "--json"]
    )
    output = StringIO()
    _handle_job_logview_save(app, args, output)
    assert target.read_bytes() == raw
    source = json.loads(output.getvalue())["data"]["source"]
    assert (source["requestId"], source["primaryProvenance"]["requestId"], source["parserProvenance"]["requestId"]) == (
        "entity", "missing-matrix", "parser",
    )
    assert api.read.call_args.args[1].endswith("/fix_project/instance/fixture/type/sql/matrix/sourceEntity")
    assert "SELECT 1" not in output.getvalue()


def test_logview_result_export_requires_the_source_capability(monkeypatch):
    backend = OperationWorkflows()
    backend.settings = {"region_name": "cn-shanghai"}
    api = OperationSources(backend)
    result = {"copyAndExportEnable": False, "format": "TEXT", "resultStr": "some result"}
    api.read = Mock(side_effect=[{"data": "sql"}, {"data": result}])
    monkeypatch.setattr("maxc_cli.workflows.operations.OperationSources", lambda *_: api)
    with pytest.raises(PermissionDeniedError, match="did not enable result export"):
        backend.save_logview_detail("fix_project", "fixture", "result")
    assert api.read.call_args.args == ("GetErrorMsg", "/api/v1/inner/logview/project/fix_project/instance/fixture/errorMsg")


def test_logview_source_entity_does_not_export_a_matrix_error(monkeypatch):
    backend = OperationWorkflows()
    backend.settings = {"region_name": "cn-shanghai"}
    api = OperationSources(backend)
    api.read = Mock(side_effect=[{"data": "sql"}, {"data": {"result": 103002, "message": "missing"}}])
    monkeypatch.setattr("maxc_cli.workflows.operations.OperationSources", lambda *_: api)
    with pytest.raises(FeatureUnavailableError, match="did not return the requested source entity"):
        backend.save_logview_detail("fix_project", "fixture", "source-entity")


def test_worker_detail_attachment_checks_instance_and_uses_the_full_source(monkeypatch, tmp_path):
    backend = OperationWorkflows()
    backend.settings = {"region_name": "cn-shanghai"}
    api = OperationSources(backend)
    basic = {"projectName": "fix_project", "id": "fixture", "regionId": "cn-shanghai",
             "startTime": 123, "endTime": 999}
    detail = {"startTime": 123, "endTime": 999, "jobs": [{"tasks": [{"instances": [{"id": "worker"}]}]}]}
    api.read = Mock(side_effect=[
        {"data": "sql", "requestId": "parser"},
        {"data": basic, "requestId": "basic"},
        {"data": detail, "requestId": "detail"},
    ])
    monkeypatch.setattr("maxc_cli.workflows.operations.OperationSources", lambda *_: api)
    app = SimpleNamespace(job_logview_detail_attachment=backend.save_logview_detail, log=Mock())
    target = tmp_path / "workers.json"
    args = build_parser().parse_args(
        ["job", "logview", "save", "fixture", "--project", "fix_project", "--kind", "worker-details",
         "--output", str(target), "--json"],
    )
    result = StringIO()
    _handle_job_logview_save(app, args, result)
    assert api.read.call_args.args == (
        "GetMatrixByParserTypeAndId", "/api/v1/inner/logview/project/fix_project/instance/fixture/type/sql/matrix/logviewTable",
    )
    assert api.read.call_args.kwargs["query"] == {"h": " ", "version": "detail", "extendParams": '{"version": "detail"}'}
    assert json.loads(target.read_bytes()) == detail
    source = json.loads(result.getvalue())["data"]["source"]
    assert (source["requestId"], source["instanceProvenance"]["requestId"], source["parserProvenance"]["requestId"]) == (
        "detail", "basic", "parser",
    )
    api.read.side_effect = [
        {"data": "sql"}, {"data": basic}, {"data": {**detail, "endTime": 998}, "requestId": "mismatch"},
    ]
    args.output = str(tmp_path / "missing.json")
    with pytest.raises(BackendConnectionError, match="original instance time bounds"):
        _handle_job_logview_save(app, args, StringIO())
    assert not (tmp_path / "missing.json").exists()


def test_missing_job_record_preserves_live_api_header_receipt(monkeypatch):
    backend = SimpleNamespace(
        settings={"region_name": "cn-shanghai"},
        client=SimpleNamespace(account=SimpleNamespace(access_id="fixture", secret_access_key="fixture")),
    )
    client = Mock()
    client.return_value.call_api.return_value = {
        "body": {"data": None}, "headers": {"X-Acs-Request-Id": "empty-source-receipt"},
    }
    monkeypatch.setattr("alibabacloud_tea_openapi.client.Client", client)
    with pytest.raises(NotFoundError) as failure:
        OperationSources(backend).maxcompute("GetJobInfo", "/api/v1/jobs/fixture/info", not_found_if_empty=True)
    assert failure.value.to_payload().context["requestId"] == "empty-source-receipt"


@pytest.mark.parametrize("command", ["estimate", "daily-summary"])
def test_billing_help_explains_source_timezone(capsys, command):
    with pytest.raises(SystemExit) as result:
        build_parser().parse_args(["billing", command, "--help"])
    assert result.value.code == 0
    output = capsys.readouterr().out
    assert "Set TIMEZONE" in output
    assert "window.timezone" in output
    assert "exclusive end" in output


def test_daily_billing_summary_uses_the_original_date_aggregate(monkeypatch):
    backend = OperationWorkflows()
    backend.settings = {"region_name": "cn-shanghai"}
    api = OperationSources(backend)
    api.read = Mock(return_value={"requestId": "date-source", "data": [
        {"dateTime": "20261203", "cost": "0.0000001", "currency": "CNY",
         "itemBills": [{"itemName": "SQL", "cost": "0.0000001", "currency": "CNY", "percentage": "100.0"}]},
        {"dateTime": "20261204"},
    ]})
    monkeypatch.setattr("maxc_cli.workflows.operations.OperationSources", lambda *_: api)
    monkeypatch.setenv("TIMEZONE", "Asia/Shanghai")
    result = backend.read_ops("billing_daily_summary", {
        "scope": {"kind": "source_project_id", "name": "fix_project"},
        "window": {"start": "2026-12-03", "end": "2026-12-05"}, "groupBy": ["project"], "topN": 5,
    })
    api.read.assert_called_once_with("SumBillsByDate", "/api/v1/bills/sumByDate", method="POST", body={
        "startDate": 1796227200000, "endDate": 1796399999999, "statsType": "PROJECT",
        "projectNames": ["fix_project"], "topN": 5,
    })
    assert result["provenance"]["requestId"] == "date-source"
    assert result["days"][0]["cost"] == "0.0000001"
    assert result["days"][1]["cost"] is None
    assert result["coverage"] == {"complete": True, "groupDetailComplete": False}


@pytest.mark.parametrize("operation", ["billing_charges_query", "billing_daily_summary"])
def test_billing_requires_timezone_and_rejects_conflicting_window(monkeypatch, operation):
    api = Mock()
    request = {"scope": {"kind": "principal"}, "window": {"start": "2026-12-03", "end": "2026-12-04"}}
    monkeypatch.delenv("TIMEZONE", raising=False)
    monkeypatch.setenv("MAXC_BILLING_SOURCE_TIMEZONE", "Asia/Shanghai")
    with pytest.raises(FeatureUnavailableError, match="Set TIMEZONE"):
        OperationWorkflows()._ops_billing(api, operation, request)
    monkeypatch.setenv("TIMEZONE", "Asia/Shanghai")
    request["window"]["timezone"] = "UTC"
    with pytest.raises(ValidationError, match="window.timezone must match TIMEZONE"):
        OperationWorkflows()._ops_billing(api, operation, request)
    assert not api.mock_calls


def test_tunnel_summary_uses_matching_denominators_and_preserves_source_ids(monkeypatch):
    start = 1796347200
    end = start + 180
    backend = OperationWorkflows()
    backend.describe_project = Mock()
    api = Mock()
    api.maxcompute.side_effect = [
        ({"name": "request", "period": 60, "metrics": [{"metric": {"project": "bird"},
          "values": [[float(start), 4], [float(start + 60), 3]]}]}, {"requestId": "success"}),
        ({"name": "request", "period": 60, "metrics": [{"metric": {"project": "bird"},
          "values": [[start, 8], [start + 120, 10]]}]}, {"requestId": "total"}),
    ]
    import maxc_cli.workflows.operations as ops_module
    monkeypatch.setattr(ops_module, "time_window", lambda value: (start, end))
    result = backend._ops_tunnel_summary(api, "tunnel_metrics_summary", {
        "project": "bird", "window": {}, "metric": "request",
    })
    assert result["successRate"]["latest"] == [start, 0.5]
    assert type(result["success"]["latest"][0]) is int
    assert result["coverage"]["pairedSamples"] == 1
    assert result["coverage"]["numeratorSamples"] == result["coverage"]["denominatorSamples"] == 2
    assert [source["requestId"] for source in result["sources"]] == ["success", "total"]
    assert api.maxcompute.call_args_list[0].kwargs["body"] == {
        "groupList": ["project"], "project": "bird", "codeList": [200, 201],
    }
    assert api.maxcompute.call_args_list[1].kwargs["body"] == {"groupList": ["project"], "project": "bird"}


def test_tunnel_summary_parser_dispatches_without_a_write_flag(tmp_path):
    parser = build_parser()
    file = tmp_path / "summary.json"
    file.write_text('{"project":"bird","window":{}}')
    args = parser.parse_args(["data", "tunnel", "metrics", "--summary", "slot", "--file", str(file)])
    assert not args.allow_write
    app = SimpleNamespace(ops_read=Mock(return_value=Envelope(command="data.tunnel.metrics", status="success")))
    args.handler(app, args, StringIO())
    app.ops_read.assert_called_once_with(
        "data.tunnel.metrics", "tunnel_metrics_summary", {"project": "bird", "window": {}, "metric": "slot"}
    )


def test_schedule_is_top_level_and_ops_is_removed():
    output = StringIO()
    assert run(["ops", "evidence", "--stdin", "--json"], stdout=output) == 2
    assert json.loads(output.getvalue())["error"]["code"] == "ARGUMENT_ERROR"
    commands = {item["command"] for item in _command_manifest(build_parser())["commands"]}
    assert not any(command == "ops" or command.startswith("ops.") for command in commands)
    assert {command for command in commands if command.startswith("schedule.")} == {
        *(f"schedule.maxagent.{verb}" for verb in ("list", "get", "runs", "create", "update", "trigger", "delete")),
        "schedule.maxcompute.list", "schedule.maxcompute.get", "schedule.maxcompute.runs",
    }


def test_ops_registered_users_and_tenant_info_keep_their_distinct_sources(monkeypatch):
    backend = OperationWorkflows()
    backend.settings = {"region_name": "cn-shanghai"}
    api = OperationSources(backend)
    api.read = Mock(side_effect=[
        {"data": {"tenantId": "test-tenant", "settings": {"modelEnabled": True}}, "requestId": "tenant-source"},
        {"data": {"pageNumber": 1, "pageSize": 1, "totalCount": 2,
                  "users": [{"accountName": "fixture", "accountType": "ALIYUN", "roles": ["unexpected"]}]},
         "requestId": "users-source"},
    ])
    monkeypatch.setattr("maxc_cli.workflows.operations.OperationSources", lambda *_: api)
    tenant = backend.read_ops("audit_details_get", {"section": "tenant-info"})
    assert tenant["provenance"]["requestId"] == "tenant-source"
    assert tenant["value"] == {"tenantId": "test-tenant", "settings": {"modelEnabled": True}}
    users = backend.read_ops("audit_details_get", {"section": "registered-users", "page": {"limit": 1}})
    assert users["value"] == {"users": [{"accountName": "fixture", "accountType": "ALIYUN"}], "totalCount": 2}
    assert users["nextCursor"]
    assert api.read.call_args_list[0].args == ("GetTenant", "/api/v1/tenants")
    assert api.read.call_args.args == ("ListUsers", "/api/v1/users")
    assert api.read.call_args.kwargs["query"] == {"pageNumber": 1, "pageSize": 1}


def test_ops_project_inventory_preserves_prefix_and_quota_scope(monkeypatch):
    backend = OperationWorkflows()
    backend.settings = {"region_name": "cn-shanghai"}
    api = OperationSources(backend)
    api.read = Mock(return_value={"data": {
        "marker": "next-source-marker", "projects": [{"name": "fixture_project", "defaultQuota": "fixture-quota"}],
    }, "requestId": "project-source"})
    monkeypatch.setattr("maxc_cli.workflows.operations.OperationSources", lambda *_: api)
    request = {"section": "project-inventory", "prefix": "fixture", "quotaNickName": "fixture-quota", "page": {"limit": 1}}
    result = backend.read_ops("project_controls_get", request)
    assert result["nextCursor"]
    assert result["value"]["projects"][0]["name"] == "fixture_project"
    assert api.read.call_args.args == ("ListProjects", "/api/v1/projects")
    assert api.read.call_args.kwargs["query"] == {
        "prefix": "fixture", "quotaNickName": "fixture-quota", "maxItem": 1, "marker": None,
    }
    api.read.return_value["data"]["projects"][0]["name"] = "outside_project"
    with pytest.raises(BackendConnectionError):
        backend.read_ops("project_controls_get", request)


def test_ops_auto_cluster_inventory_preserves_project_scoped_filters(monkeypatch):
    backend = OperationWorkflows()
    backend.settings = {"region_name": "cn-shanghai"}
    api = OperationSources(backend)
    api.maxcompute = Mock(return_value=({"pageNumber": 1, "pageSize": 1, "totalCount": 2,
                                       "autoClusterList": [{"project": "fixture_project", "table": "some_table"}]},
                                      {"requestId": "auto-cluster-source"}))
    monkeypatch.setattr("maxc_cli.workflows.operations.OperationSources", lambda *_: api)
    request = {"project": "fixture_project", "table": "some_table", "timeBasis": "since_created",
               "sortField": "dataSize", "order": "desc", "page": {"limit": 1}}
    result = backend.read_ops("auto_cluster_inventory_list", request)
    assert result["nextCursor"]
    api.maxcompute.assert_called_once_with(
        "ListAutoClusterInfoByProject", "/api/v1/projects/fixture_project/autoCluster/info",
        query={"pageNumber": 1, "pageSize": 1, "sinceCreated": True, "table": "some_table",
               "sortField": "dataSize", "order": False},
    )
    with pytest.raises(ValidationError):
        backend.read_ops("auto_cluster_inventory_list", {**request, "table": "different_table",
                                                        "page": {"limit": 1, "cursor": result["nextCursor"]}})


def test_ops_schedule_changes_use_the_exact_account_task_and_mutation_route(monkeypatch):
    from maxc_cli.workflows.operation_writes import run_ops_write

    api = Mock()
    api.read.return_value = {"data": {"taskId": "fixture-task", "agentType": "MaxAgent-Ops"}}
    api._request.return_value = {"data": {"taskId": "fixture-task", "executionId": "fixture-run"}}
    monkeypatch.setattr("maxc_cli.workflows.operation_writes.OperationSources", lambda *_: api)
    with pytest.raises(ValidationError, match="Confirm the exact"):
        run_ops_write(None, "schedule.trigger", {"task_id": "fixture-task", "confirm_task_id": "other"})
    api.read.assert_not_called()
    assert run_ops_write(None, "schedule.trigger", {
        "task_id": "fixture-task", "confirm_task_id": "fixture-task",
    })["result"] == {"taskId": "fixture-task", "executionId": "fixture-run"}
    api._request.assert_called_once_with(
        "TriggerTimeTask", "/api/v1/ai/time-tasks/trigger", method="POST", query={},
        body={"taskId": "fixture-task"}, write=True, request_body_type="json",
    )
    api._request.reset_mock()
    api.read.return_value["data"]["agentType"] = "MaxAgent-Data"
    with pytest.raises(ValidationError, match="Select a MaxAgent schedule managed by this command"):
        run_ops_write(None, "schedule.delete", {"task_id": "fixture-task", "confirm_task_id": "fixture-task"})
    api._request.assert_not_called()


@pytest.mark.parametrize(("path", "operation", "section", "payload"), [
    ("schedule.get", "agent_schedule_get", "detail", {"taskId": "ops-task"}),
    ("schedule.runs", "agent_schedule_get", "executions", {"taskId": "ops-task"}),
    ("quota.plan.get", "quota_details_get", "plan", {"nickname": "analytics", "planName": "weekday"}),
    ("quota.effective-plan.get", "quota_details_get", "effective-plan", {"nickname": "analytics"}),
    ("quota.schedule.get", "quota_details_get", "schedule", {"nickname": "analytics"}),
    ("quota.routing-rule.get", "quota_details_get", "routing-rule", {"quotaPath": "analytics", "ruleName": "route"}),
    ("meta.project.user", "project_controls_get", "user", {"project": "analytics", "userId": "fixture"}),
])
def test_resource_read_path_selects_a_fixed_source(tmp_path, path, operation, section, payload):
    parser = build_parser()
    request_file = tmp_path / "request.json"
    request_file.write_text(json.dumps(payload))
    args = parser.parse_args([*public_name(path).split("."), "--file", str(request_file)])
    app = SimpleNamespace(ops_read=Mock(return_value=Envelope(command=path, status="success")))
    args.handler(app, args, StringIO())
    app.ops_read.assert_called_once_with(path, operation, {"section": section, **payload})

    request_file.write_text(json.dumps({**payload, "section": "other"}))
    with pytest.raises(ValidationError, match="command path selects"):
        args.handler(app, args, StringIO())
    assert app.ops_read.call_count == 1


@pytest.mark.parametrize(("envelope", "status"), (
    ({}, "not_returned"),
    ({"userInfoPermission": None}, "not_returned"),
    ({"userInfoPermission": {}}, "available"),
    ({"userInfoPermission": {"roles": [], "acl": {"Table": []}}}, "available"),
))
def test_exact_project_user_permissions_preserves_source_omissions(envelope, status):
    api = Mock()
    api.read.return_value = {**envelope, "requestId": "source-request"}
    request = {"project": "my_proj", "userName": "ALIYUN$fixture"}
    result = OperationWorkflows()._ops_user_permissions(api, "project_user_permissions_get", request)
    api.read.assert_called_once_with(
        "ListUserPermissionsByProject", "/api/v1/projects/user/Permissions",
        query={"projectName": "my_proj", "userName": "ALIYUN$fixture"},
    )
    api.provenance.assert_called_once_with("ListUserPermissionsByProject", "source-request", service="MaxCompute")
    assert result["target"] == request
    assert result["documentStatus"] == status
    assert ("permissions" in result) == ("userInfoPermission" in envelope)
    assert result.get("permissions") == envelope.get("userInfoPermission")


def test_catalog_search_deduplicates_source_entries_across_processes_and_pages(tmp_path):
    sales = {"name": "namespaces/123456/projects/p/schemas/s/tables/sales"}
    other_sales = {"name": "projects/q/schemas/s/tables/sales"}
    refunds = {"name": "projects/q/schemas/s/tables/sales_refunds"}
    backend = catalog_backend(tmp_path, [
        {"entries": [sales, sales, other_sales], "nextPageToken": "source + / ="},
    ])
    rows, cursor = backend.catalog_search_page("sales", limit=3)
    assert [row["qualified_name"] for row in rows] == ["p.s.sales", "q.s.sales"]

    repeated_page = {"entries": [sales, other_sales], "nextPageToken": "third"}
    resumed = catalog_backend(tmp_path, [repeated_page, repeated_page, {"entries": [sales, refunds]}])
    with pytest.raises(ValidationError):
        resumed.catalog_search_page("refunds", limit=3, cursor=cursor)
    rows, next_cursor = resumed.catalog_search_page("sales", limit=3, cursor=cursor)
    assert rows == []
    assert resumed._account_catalog_request.call_args.kwargs["params"]["pageToken"] == "source + / ="
    assert resumed.catalog_search_page("sales", limit=3, cursor=cursor) == (rows, next_cursor)
    rows, finished = resumed.catalog_search_page("sales", limit=3, cursor=next_cursor)
    assert [row["qualified_name"] for row in rows] == ["q.s.sales_refunds"]
    assert finished is None
    assert resumed._account_catalog_request.call_count == 3

    another = catalog_backend(tmp_path, [], principal="123456:someone")
    with pytest.raises(ValidationError):
        another.catalog_search_page("sales", limit=3, cursor=cursor)
    another._account_catalog_request.assert_not_called()


def test_catalog_search_resumes_old_source_cursor_and_rejects_missing_new_state(tmp_path):
    entry = {"name": "projects/p/schemas/s/tables/sales"}
    scope = ["catalog-search", "123456", "https://catalog.example.test/api", None, None, "name", "sales", 2]
    legacy = source_cursor("first", scope)
    backend = catalog_backend(tmp_path / "original", [{"entries": [entry, entry], "nextPageToken": "second"}])
    rows, cursor = backend.catalog_search_page("sales", limit=2, cursor=legacy)
    assert [row["qualified_name"] for row in rows] == ["p.s.sales"]
    assert backend._account_catalog_request.call_args.kwargs["params"]["pageToken"] == "first"

    empty = catalog_backend(tmp_path / "separate", [])
    with pytest.raises(ValidationError, match="continuation state is missing"):
        empty.catalog_search_page("sales", limit=2, cursor=cursor)
    empty._account_catalog_request.assert_not_called()


def test_catalog_search_uses_environment_account_for_ram_identity(tmp_path, monkeypatch):
    sales = {"name": "namespaces/123456/projects/p/schemas/s/tables/sales"}
    backend = catalog_backend(tmp_path, [{"entries": [sales]}])
    backend.whoami_info = lambda: (
        {"principal_id": "p4_987", "principal_type": "RAM_USER", "semantic_namespace": None},
        [],
    )
    backend.resolved_auth = SimpleNamespace(
        auth_type="access_key",
        setting_sources={"access_id": "environment", "secret_access_key": "environment", "security_token": "unset"},
    )
    monkeypatch.setenv("MAXCOMPUTE_ACCOUNT_ID", "123456")
    rows, cursor = backend.catalog_search_page("sales", limit=5)
    assert [row["qualified_name"] for row in rows] == ["p.s.sales"]
    assert cursor is None
    assert backend._account_catalog_request.call_args.args[:2] == (
        "POST", "/api/catalog/v1alpha/namespaces/123456:search",
    )
    monkeypatch.setenv("MAXCOMPUTE_ACCOUNT_ID", "987")
    with pytest.raises(ValidationError):
        backend.catalog_search_page("sales", limit=5)


def test_metadata_batch_and_source_job_runs_keep_their_envelope_shape():
    data = {"items": [{"sections": {}, "errors": {"definition": {"code": "PERMISSION_DENIED"}}}], "complete": False}
    envelope = Envelope(command="meta.describe", status="success", data=data)
    assert envelope.to_dict()["data"] == data
    rows = {"runs": [{"jobRef": {"project": "bird", "instanceId": "j"}}], "nextCursor": "page2"}
    assert Envelope(command="job.list", status="success", data=rows).to_dict()["data"] == rows


JOB_WINDOW = {"start": "2026-11-27T12:00:00+08:00", "end": "2026-11-27T13:00:00+08:00"}


def test_time_window_respects_offsets_and_zone_precedence_and_dst(monkeypatch):
    from maxc_cli.workflows.operations import time_window

    local = {"start": "2026-11-27", "end": "2026-11-28"}
    monkeypatch.setenv("TIMEZONE", "Asia/Shanghai")
    assert time_window(local) == time_window({
        "start": "2026-11-27T00:00:00+08:00", "end": "2026-11-28T00:00:00+08:00",
    })
    assert time_window({**local, "timezone": "UTC"}) == time_window({
        "start": "2026-11-27T00:00:00Z", "end": "2026-11-28T00:00:00Z",
    })

    monkeypatch.setenv("TIMEZONE", "America/New_York")
    start, end = time_window({"start": "2026-11-01", "end": "2026-11-02"}, max_days=1)
    assert end - start == 25 * 3600
    for instant in ("2026-03-08T02:30:00", "2026-11-01T01:30:00"):
        with pytest.raises(ValidationError, match="explicit UTC offset"):
            time_window({"start": instant, "end": "2026-11-02"})

    monkeypatch.delenv("TIMEZONE")
    with pytest.raises(ValidationError, match="window.timezone or TIMEZONE"):
        time_window(local)
    monkeypatch.setenv("TIMEZONE", "not-a-timezone")
    start, end = time_window(JOB_WINDOW)
    assert end - start == 3600


def test_window_cursors_reject_timezone_change(monkeypatch):
    from maxc_cli.workflows.operation_details import read_metering

    monkeypatch.setenv("TIMEZONE", "Asia/Shanghai")
    window = {"start": "2026-11-27T12:00:00", "end": "2026-11-27T13:00:00"}
    meter_request = {"section": "instances", "project": "bird", "window": window, "page": {"limit": 1}}
    periodic_request = {"project": "bird", "name": "daily_task", "window": window}
    api = SimpleNamespace(
        region="cn-shanghai",
        read=Mock(return_value={"data": {"totalCount": 2}}),
        maxcompute=Mock(return_value=({"dataList": [], "marker": "next"}, {})),
        provenance=Mock(return_value={}),
    )
    backend = OperationWorkflows()
    meter = read_metering(api, meter_request)
    periodic = backend._ops_periodic(api, "periodic_task_job_list", periodic_request)
    assert periodic["nextCursor"] and meter["nextCursor"]

    monkeypatch.setenv("TIMEZONE", "UTC")
    with pytest.raises(ValidationError, match="same command and scope"):
        read_metering(api, {**meter_request, "page": {"limit": 1, "cursor": meter["nextCursor"]}})
    with pytest.raises(ValidationError, match="same command and scope"):
        backend._ops_periodic(api, "periodic_task_job_list", {
            **periodic_request, "page": {"cursor": periodic["nextCursor"]},
        })
    api.read.assert_called_once()
    api.maxcompute.assert_called_once()
JOB_TIMESTAMP = 1795752300


def test_project_control_reads_validate_source():
    from maxc_cli.exceptions import BackendConnectionError
    from maxc_cli.workflows.operation_details import read_details

    api = SimpleNamespace(region="cn-shanghai", read=Mock(), provenance=Mock(return_value={"requestId": "request"}))

    def read(section, **target):
        return read_details(api, "project_controls_get", {"section": section, **target})

    api.read.return_value = {"data": {}, "requestId": "request"}
    assert read("properties", project="bird")["value"] == {}
    api.read.assert_called_with("GetProjectProperties", "/api/v1/projects/bird/properties",
                                method="GET", query={}, body=None)
    api.read.return_value = {"data": {"name": "bird", "defaultQuota": "pool"}}
    assert read("quota-binding", project="bird")["value"] == {
        "project": "bird", "defaultQuota": "pool", "defaultQuotaPresent": True,
    }
    api.read.return_value = {"data": {"name": "bird"}}
    assert read("quota-binding", project="bird")["value"]["defaultQuotaPresent"] is False
    with pytest.raises(BackendConnectionError):
        read("status", project="bird")
    for status in ("AVAILABLE", "FROZEN_BY_USER", "FROZEN"):
        api.read.return_value = {"data": {"name": "bird", "status": status, "defaultQuota": "pool"}}
        assert read("status", project="bird")["value"] == {"project": "bird", "status": status}
    api.read.return_value = {"data": {"name": "other", "status": "AVAILABLE"}}
    with pytest.raises(BackendConnectionError):
        read("status", project="bird")

    api.read.return_value = {"data": False}
    assert read("multi-az")["value"] is False
    with pytest.raises(ValidationError):
        read("multi-az", project="bird")

    api.read.return_value = {"data": []}
    assert read("egress", project="bird")["value"] == []
    api.read.return_value = {"data": {"id": "1234"}}
    assert read("user", project="bird", userId="1234")["value"] == {"id": "1234"}
    with pytest.raises(BackendConnectionError):
        read("user", project="bird", userId="5678")

    api.read.return_value = {"data": {"dataList": [{"name": "ext"}], "marker": "continuation"}}
    external = read("external-projects", page={"limit": 1})
    assert external["nextCursor"] and external["value"]["dataList"] == [{"name": "ext"}]
    assert api.read.call_args.kwargs["query"] == {"maxItem": 1, "marker": None}
    api.read.return_value = {"data": {"externalProjectName": "ext", "foreignServerName": "source",
                                     "unrecognized": "discard"}}
    assert read("external-project", project="ext")["value"] == {
        "externalProjectName": "ext", "foreignServerName": "source",
    }
    assert api.read.call_args.kwargs["query"] == {"verbose": True}


def test_project_user_views_share_the_source_and_bind_pagination():
    backend = OperationWorkflows()
    api = SimpleNamespace(region="cn-shanghai", maxcompute=Mock())
    user = {"id": "1234", "name": "example"}
    page = {"pageSize": 1, "pageNumber": 1, "totalCount": 2, "projectUserInfoList": [user]}
    api.maxcompute.return_value = page, {"requestId": "source"}

    def read(**target):
        return backend._ops_project_users(api, "project_users_list", {"project": "bird", **target})

    target = {"userName": "example", "page": {"limit": 1}}
    first = read(view="details", **target)
    assert first["totalCount"] == 2
    assert first["users"] == [user] and first["nextCursor"]
    assert read(**target)["users"] == [{"name": "example"}]
    assert api.maxcompute.call_args.kwargs["query"] == {"userName": "example", "pageNumber": 1, "pageSize": 1}
    with pytest.raises(ValidationError):
        read(userName="different", view="details", page={"limit": 1, "cursor": first["nextCursor"]})
    api.maxcompute.return_value = {**page, "projectUserInfoList": []}, {}
    with pytest.raises(BackendConnectionError, match="incomplete page"):
        read(**target)


def test_managed_shell_blocks_sql_submission_and_does_not_replay_diagnosis(tmp_path, monkeypatch):
    from maxc_cli.app import MaxCApp
    from maxc_cli.runtime.managed_shell import MANAGED_SHELL_STATE, ManagedDiagnosisAttemptedError

    first_turn = tmp_path / "first"
    first_turn.mkdir(mode=0o700)
    monkeypatch.setenv(MANAGED_SHELL_STATE, str(first_turn))
    for invocation in (["query","run", "SELECT 1"], ["query","submit", "SELECT 1"]):
        args = build_parser().parse_args(invocation)
        with pytest.raises(PermissionDeniedError, match="Managed Bash cannot submit SQL"):
            args.handler(Mock(), args, StringIO())

    remote = Mock()
    remote.call_tool.side_effect = KeyboardInterrupt
    application = SimpleNamespace(_mcp_client=Mock(return_value=remote))
    arguments = {"project": "bird", "instance_id": "test-job"}
    call = MaxCApp._gateway_job_diagnosis
    with pytest.raises(KeyboardInterrupt):
        call(application, arguments, "test-job", on_progress=None)
    with pytest.raises(ManagedDiagnosisAttemptedError):
        call(application, arguments, "test-job", on_progress=None)
    assert remote.call_tool.call_count == 1
    second_turn = tmp_path / "second"
    second_turn.mkdir(mode=0o700)
    monkeypatch.setenv(MANAGED_SHELL_STATE, str(second_turn))
    with pytest.raises(KeyboardInterrupt):
        call(application, arguments, "test-job", on_progress=None)
    assert remote.call_tool.call_count == 2


@pytest.mark.parametrize("managed", [True, False])
def test_diagnosis_does_not_offer_gateway_retry_after_managed_attempt(tmp_path, monkeypatch, managed):
    from maxc_cli.app import MaxCApp
    from maxc_cli.runtime.managed_shell import MANAGED_SHELL_STATE

    monkeypatch.delenv(MANAGED_SHELL_STATE, raising=False)
    if managed:
        monkeypatch.setenv(MANAGED_SHELL_STATE, str(tmp_path))
    remote = Mock()
    remote.call_tool.return_value = {
        "structuredContent": {
            "ok": False,
            "request_id": "source-request",
            "error": {"code": "SOURCE_TIMEOUT", "message": "No final receipt", "retryable": True},
        },
    }
    application = SimpleNamespace(_mcp_client=Mock(return_value=remote), log=Mock())
    response = MaxCApp._gateway_job_diagnosis(application, {"project": "bird"}, "test-job", on_progress=None)
    assert response.error.code == "SOURCE_TIMEOUT"
    assert response.error.recoverable is not managed
    assert response.metadata["request_id"] == "source-request"
    remote.call_tool.assert_called_once_with(
        "maxcompute_diagnose_job", {"project": "bird"}, on_progress=None, retry_unauthorized=not managed,
    )


@pytest.mark.parametrize(("begin", "end"), [
    ("2026-12-01", "2026-12-02"),
    ("20261201", "20261202"),
])
def test_storage_compare_uses_compact_wire_dates_without_rewriting_the_target(begin, end):
    from maxc_cli.workflows.operation_details import read_details

    api = SimpleNamespace(region="cn-shanghai", read=Mock(return_value={"data": {}}),
                          provenance=Mock(return_value={"requestId": "source-id"}))
    request = {"section": "compare", "type": "size", "beginDate": begin, "endDate": end}
    receipt = read_details(api, "storage_details_get", request)
    assert api.read.call_args.kwargs["query"] == {"beginDate": "20261201", "endDate": "20261202"}
    assert receipt["target"] == request


@pytest.mark.parametrize(("section", "collection"), [
    ("disaster-recoveries", "disasterRecoveries"),
    ("disaster-progress", "disasterRecoveriesProgress"),
])
def test_same_city_fuzzy_project_pages_return_only_exact_rows_and_keep_the_source_cursor(section, collection):
    from maxc_cli.workflows.operation_details import read_details

    exact = {"projectName": "fixture"}
    related = {"projectName": "fixture-archive", "region": "cn-shanghai"}
    api = SimpleNamespace(
        region="cn-shanghai",
        read=Mock(return_value={"data": {collection: [exact, related], "totalCount": 40}}),
        provenance=Mock(return_value={"requestId": "source-id"}),
    )
    receipt = read_details(api, "resilience_get", {"section": section, "project": "fixture"})
    assert receipt["value"][collection] == [exact]
    assert receipt["nextCursor"] is not None

    api.read.return_value = {"data": {collection: [{**exact, "region": "cn-beijing"}]}}
    with pytest.raises(BackendConnectionError):
        read_details(api, "resilience_get", {"section": section, "project": "fixture"})


@pytest.mark.parametrize(("section", "payload", "collection", "row"), [
    ("disaster-zones", {"project": "fixture"}, "disasterRecoveriesAvailableZones", {"projectName": "fixture"}),
    ("disaster-tables", {"project": "fixture"}, "disasterRecoveriesTables", {"projectName": "fixture"}),
    ("disaster-partitions", {"project": "fixture", "table": "events"}, "disasterRecoveriesPartitions",
     {"projectName": "fixture", "tableName": "events"}),
])
def test_same_city_rows_allow_missing_region_but_reject_a_conflict(section, payload, collection, row):
    from maxc_cli.workflows.operation_details import read_details

    api = SimpleNamespace(region="cn-shanghai", read=Mock(return_value={"data": {collection: [row]}}),
                          provenance=Mock(return_value={"requestId": "source-id"}))
    receipt = read_details(api, "resilience_get", {"section": section, **payload})
    assert receipt["value"][collection] == [row]

    api.read.return_value = {"data": {collection: [{**row, "region": "cn-beijing"}]}}
    with pytest.raises(BackendConnectionError):
        read_details(api, "resilience_get", {"section": section, **payload})


def test_replication_and_disaster_recovery_reads_keep_project_and_missing_zone_evidence():
    from maxc_cli.exceptions import BackendConnectionError
    from maxc_cli.workflows.operation_details import read_details

    api = SimpleNamespace(region="cn-shanghai", read=Mock(), provenance=Mock(return_value={}))
    api.read.return_value = {"data": []}
    result = read_details(api, "resilience_get", {"section": "replication-regions", "project": "fixture"})
    assert result["value"] == []
    assert api.read.call_args.args == (
        "ListAvailableReplicationRegions", "/api/v1/crossRegionReplications/fixture/availableReplicationRegions",
    )

    api.read.return_value = {"data": {"disasterRecoveries": []}}
    result = read_details(api, "resilience_get", {"section": "disaster-recoveries", "project": "fixture"})
    assert result["nextCursor"] is None
    assert api.read.call_args.kwargs["query"] == {
        "projectName": "fixture", "region": "cn-shanghai", "pageNumber": 1, "pageSize": 20,
    }

    detail = {"projectName": "fixture", "drStatus": "preparing"}
    api.read.return_value = {"data": detail}
    exact = read_details(api, "resilience_get", {"section": "disaster-recovery", "project": "fixture"})
    assert exact["value"] == detail
    api.read.return_value = {"data": {"disasterRecoveries": [detail]}}
    listing = read_details(api, "resilience_get", {"section": "disaster-recoveries", "project": "fixture"})
    assert listing["value"]["disasterRecoveries"] == [detail]
    for wrong_target in ({"projectName": "other"}, {"region": "cn-beijing"}):
        api.read.return_value = {"data": {**detail, **wrong_target}}
        with pytest.raises(BackendConnectionError):
            read_details(api, "resilience_get", {"section": "disaster-recovery", "project": "fixture"})

    api.read.return_value = {"data": {}}
    result = read_details(api, "resilience_get", {"section": "disaster-zones", "project": "fixture"})
    assert result["coverage"]["sourceFieldPresent"] is False
    assert result["value"] == {}
    api.read.return_value = {"data": {"disasterRecoveriesAvailableZones": [
        {"projectName": "other_fixture", "region": "cn-shanghai"},
    ]}}
    with pytest.raises(BackendConnectionError):
        read_details(api, "resilience_get", {"section": "disaster-zones", "project": "fixture"})


@pytest.mark.parametrize("project,zone", [
    ("fixture", "cn-shanghai-f"),
    ("other", "cn-shanghai-f"),
    ("fixture", "cn-beijing-f"),
])
def test_same_city_zones_fall_back_to_scoped_project_status(project, zone):
    from maxc_cli.workflows.operation_details import read_details

    detail = {
        "projectName": project,
        "azStatusDetail": {zone: {"storageAzStatus": "inuse", "computeAzStatus": "reserved"}},
    }
    api = SimpleNamespace(
        region="cn-shanghai",
        read=Mock(side_effect=[{"data": {}, "requestId": "zones-id"}, {"data": detail, "requestId": "detail-id"}]),
        provenance=Mock(side_effect=lambda action, request_id, **_: {"action": action, "requestId": request_id}),
    )
    request = {"section": "disaster-zones", "project": "fixture"}
    if (project, zone) != ("fixture", "cn-shanghai-f"):
        with pytest.raises(BackendConnectionError):
            read_details(api, "resilience_get", request)
        return
    result = read_details(api, "resilience_get", request)
    assert result["value"] == {"disasterRecoveriesAvailableZones": [{
        "projectName": "fixture", "region": "cn-shanghai", "availableZone": "cn-shanghai-f",
        "status": {"storageAzStatus": "inuse", "computeAzStatus": "reserved"},
    }]}
    assert result["provenance"] == {"action": "GetDisasterRecovery", "requestId": "detail-id"}
    assert result["zoneListProvenance"] == {"action": "ListDisasterRecoveryAz", "requestId": "zones-id"}
    assert result["coverage"] == {"complete": False, "sourceFieldPresent": False, "statusOnly": True}
    assert api.read.call_args.args == ("GetDisasterRecovery", "/api/v1/disasterRecoveries/fixture")


def test_logview_source_entity_reads_one_exact_source_without_exposing_contents():
    source = {"settings": {"raw": "fixture"}, "sourcexml": "<fixture/>", "script": "fixture SQL"}
    api = SimpleNamespace(
        region="cn-shanghai",
        read=Mock(side_effect=[{"data": "SQL", "requestId": "parser"}, {"data": source, "requestId": "source"}]),
        provenance=Mock(side_effect=lambda _action, request_id, **_: {"requestId": request_id}),
    )
    target = {"project": "fixture", "instanceId": "fixture-instance"}
    result = OperationWorkflows()._ops_job_evidence(
        api, "job_execution_evidence_get", {"target": target, "sections": ["source-entity"]},
    )
    route = "/api/v1/inner/logview/project/fixture/instance/fixture-instance"
    assert api.read.call_count == 2
    assert api.read.call_args_list[0].args == ("GetTaskType", f"{route}/taskType")
    assert api.read.call_args_list[1].args == (
        "GetMatrixByParserTypeAndId", f"{route}/type/SQL/matrix/sourceEntity",
    )
    assert all(item.kwargs == {"query": {"h": " "}} for item in api.read.call_args_list)
    assert result == {
        "target": target, "parserType": "SQL", "sourceFields": ["settings", "sourcexml", "script"],
        "sectionStatus": {"sourceEntity": "available"}, "provenance": {"requestId": "source"},
        "parserProvenance": {"requestId": "parser"},
    }


def test_job_instance_evidence_uses_bound_logview_without_returning_job_content():
    project = "fixture"
    instance = "20261202183251616gwv2rlrne29"
    api = SimpleNamespace(
        region="cn-shanghai", read=Mock(return_value={"data": "SQL", "requestId": "parser-id"}),
        maxcompute=Mock(return_value=(
            {"id": instance, "projectName": project, "regionId": "cn-shanghai",
             "status": "Success", "startTime": 1796236371000, "endTime": 1796236382000, "latency": 10999,
             "queueLength": 0, "waitingPosition": 2,
             "command": "private SQL payload", "userName": "private owner payload"},
            {"requestId": "source-id"},
        )),
        provenance=Mock(return_value={"requestId": "parser-id"}),
    )
    request = {"target": {"project": project, "instanceId": instance}, "sections": ["instance"]}
    result = OperationWorkflows()._ops_job_evidence(api, "job_execution_evidence_get", request)
    root = f"/api/v1/inner/logview/project/{project}/instance/{instance}"
    assert api.read.call_args.args == ("GetTaskType", f"{root}/taskType")
    assert api.maxcompute.call_args.args == ("GetMatrixByParserTypeAndId", f"{root}/type/SQL/matrix/logviewBasic")
    assert result["provenance"]["requestId"] == "source-id"
    assert result["parserProvenance"]["requestId"] == "parser-id"
    assert result["instance"] == {
        "instanceId": instance, "project": project, "region": "cn-shanghai", "parserType": "SQL",
        "timeUnit": "epoch_milliseconds", "status": "Success",
        "startTime": 1796236371000, "endTime": 1796236382000,
        "wallClockMs": 11000, "sourceLatencyMs": 10999, "queueLength": 0, "waitingPosition": 2,
    }
    api.maxcompute.return_value[0]["endTime"] = 1796236370000
    inconsistent = OperationWorkflows()._ops_job_evidence(api, "job_execution_evidence_get", request)
    assert inconsistent["coverage"]["complete"] is False
    assert "wallClockMs" not in inconsistent["instance"]
    assert inconsistent["instance"]["sourceLatencyMs"] == 10999
    api.maxcompute.return_value[0]["id"] = "unrelated"
    with pytest.raises(BackendConnectionError):
        OperationWorkflows()._ops_job_evidence(api, "job_execution_evidence_get", request)
    api.maxcompute.reset_mock()
    api.read.return_value = {"data": None}
    with pytest.raises(FeatureUnavailableError) as unavailable:
        OperationWorkflows()._ops_job_evidence(api, "job_execution_evidence_get", request)
    assert unavailable.value.context["sourceCode"] == "LOGVIEW_PARSER_UNAVAILABLE"
    api.maxcompute.assert_not_called()


@pytest.mark.parametrize("sql, status, schema, namespace, attribution, refresh", [
    ("ALTER MATERIALIZED VIEW default.orders_mv REBUILD;", "Success", "default", True, "matched", "success"),
    ("alter materialized view `fixture`.`default`.`orders_mv` rebuild", "Failed", "default", False, "matched", "failed"),
    ("ALTER MATERIALIZED VIEW default.orders_mv REBUILD", "Success", "analytics", True, "mismatch", "unknown"),
    ("ALTER MATERIALIZED VIEW other.default.orders_mv REBUILD", "Success", "default", True, "mismatch", "unknown"),
    ("ALTER MATERIALIZED VIEW orders_mv REBUILD", "Success", "default", True, "unverified", "unknown"),
    ("ALTER MATERIALIZED VIEW default.orders_mv REBUILD; SELECT 1", "Success", "default", True, "unverified", "unknown"),
    ("ALTER MATERIALIZED VIEW default.orders_mv REBUILD", "Running", "default", True, "matched", "unknown"),
    ("ALTER MATERIALIZED VIEW default.orders_mv REBUILD", "Success", "default", False, "unverified", "unknown"),
])
def test_refresh_evidence_binds_original_statement_to_the_requested_view(sql, status, schema, namespace, attribution, refresh):
    instance = "20261202183251616gwv2rlrne29"
    route = f"/api/v1/inner/logview/project/fixture/instance/{instance}"
    api = SimpleNamespace(
        region="cn-shanghai",
        read=Mock(side_effect=[{"data": "SQL", "requestId": "parser"}, {
            "data": {"script": sql, "settings": {"settings": json.dumps({
                "odps.namespace.schema": namespace, "odps.sql.allow.namespace.schema": namespace,
            })}},
            "requestId": "statement",
        }]),
        maxcompute=Mock(return_value=(
            {"id": instance, "projectName": "fixture", "regionId": "cn-shanghai", "status": status},
            {"requestId": "instance"},
        )),
        provenance=lambda action, request_id, **kwargs: {"requestId": request_id},
    )
    request = {"target": {"project": "fixture", "instanceId": instance}, "sections": ["mv-refresh"],
               "view": {"schema": schema, "name": "orders_mv"}}

    result = OperationWorkflows()._ops_job_evidence(api, "job_execution_evidence_get", request)

    assert [call.args[1] for call in api.read.call_args_list] == [
        f"{route}/taskType", f"{route}/type/SQL/matrix/sourceEntity",
    ]
    assert api.maxcompute.call_args.args[1] == f"{route}/type/SQL/matrix/logviewBasic"
    assert result["attribution"] == attribution
    assert result["refreshStatus"] == refresh
    assert result["coverage"]["complete"] == (refresh != "unknown")
    assert result["instance"]["status"] == status
    assert [result[key]["requestId"] for key in ("parserProvenance", "provenance", "instanceProvenance")] == [
        "parser", "statement", "instance",
    ]
    assert sql not in json.dumps(result)


@pytest.mark.parametrize("timestamp", [
    "2026-12-03 02:32:51.727066 +0800",
    "2026-12-03T02:32:51.727066+08:00",
    "2026-12-02T18:32:51.727066Z",
])
def test_logview_timeline_retains_only_timestamped_stages_and_the_requested_limit(timestamp):
    instance = "20261202183251616gwv2rlrne29"
    payload = {"id": instance, "projectName": "fixture", "regionId": "cn-shanghai",
               "status": "Success", "startTime": 1796236371000, "endTime": 1796236382000,
               "queueLength": 5, "waitingPosition": None,
               "subStatus": [{"description": "Incomplete stage", "startTime": "2026-12-03 02:32:51"},
                             {"description": "Waiting for scheduling", "startTime": timestamp, "reserved": "private"},
                             {"description": "Waiting for execution", "startTime": timestamp}]}
    api = SimpleNamespace(region="cn-shanghai", read=Mock(return_value={"data": "SQL"}),
                          maxcompute=Mock(return_value=(payload, {"requestId": "timeline-id"})),
                          provenance=Mock(return_value={}))
    request = {"target": {"project": "fixture", "instanceId": instance}, "sections": ["timeline"], "limit": 1}
    result = OperationWorkflows()._ops_job_evidence(api, "job_execution_evidence_get", request)
    assert result["timeline"] == [{"name": "Waiting for scheduling", "startTime": timestamp}]
    assert result["provenance"]["requestId"] == "timeline-id"
    assert result["instance"]["queueLength"] == 5 and "waitingPosition" not in result["instance"]
    assert result["coverage"] == {"complete": True, "timelineSourceCount": 3, "timelineReturned": 1}
    api.read.reset_mock()
    with pytest.raises(ValidationError):
        OperationWorkflows()._ops_job_evidence(api, "job_execution_evidence_get", {**request, "limit": 0})
    api.read.assert_not_called()


@pytest.mark.parametrize(
    ("section", "action", "suffix", "payload", "count", "available"),
    [
        ("execution-history", "GetMatrixByParserTypeAndId", "type/SQL/matrix/logviewHistory",
         [{"name": "SQL_0", "startTime": 1700000000000, "status": "Success"}], 1, True),
        ("substatus-history", "GetSubStatusHistory", "subStatusHistory", None, None, False),
        ("operation-history", "GetOperationHistory", "operationHistory", [], 0, True),
    ],
)
def test_logview_histories_use_the_native_section(section, action, suffix, payload, count, available):
    source = {"data": payload, "requestId": "history-receipt"}
    responses = [{"data": "SQL", "requestId": "parser"}, source] if section == "execution-history" else [source]
    api = SimpleNamespace(region="cn-shanghai", read=Mock(side_effect=responses),
                          provenance=lambda action, request_id, **_: {"action": action, "requestId": request_id})
    target = {"project": "fixture", "instanceId": "fixture-instance"}
    result = OperationWorkflows()._ops_job_evidence(
        api, "job_execution_evidence_get", {"target": target, "sections": [section]},
    )
    assert api.read.call_count == len(responses)
    assert api.read.call_args.args == (action, f"/api/v1/inner/logview/project/fixture/instance/fixture-instance/{suffix}")
    assert result["coverage"]["complete"] is available
    assert result.get("sourceCount") == count
    assert result["provenance"]["requestId"] == "history-receipt"


def test_logview_job_graph_preserves_fuxi_job_names_and_budget():
    payload = {"nodes": [{"id": "job-id", "nodeType": "FUXI_JOB",
                          "value": {"graphName": "source-job", "settings": {"raw": "private"}}},
                         {"id": "other-job", "nodeType": "FUXI_JOB"}], "edges": []}
    api = SimpleNamespace(region="cn-shanghai",
                          read=Mock(side_effect=[{"data": "SQL"}, {"data": payload, "requestId": "graph"}]),
                          provenance=lambda action, request_id, **_: {"requestId": request_id})
    request = {"target": {"project": "fixture", "instanceId": "fixture-instance"},
               "sections": ["job-graph"], "limit": 1}
    result = OperationWorkflows()._ops_job_evidence(api, "job_execution_evidence_get", request)
    assert result["value"]["nodes"] == [{"id": "job-id", "nodeType": "FUXI_JOB", "graphName": "source-job"}]
    assert result["value"]["nodeCount"] == 2
    assert not result["coverage"]["complete"]
    assert result["provenance"]["requestId"] == "graph"


@pytest.mark.parametrize(("responses", "action", "request_id"), [
    ([{"data": "invalid/parser", "requestId": "parser"}], "GetTaskType", "parser"),
    ([{"data": "SQL", "requestId": "parser"}, {"data": "not a graph", "requestId": "graph"}],
     "GetMatrixByParserTypeAndId", "graph"),
])
def test_logview_graph_errors_retain_the_exact_source_receipt(responses, action, request_id):
    api = OperationSources(SimpleNamespace(settings={"region_name": "cn-shanghai"}))
    api.read = Mock(side_effect=responses)
    target = {"project": "fixture", "instanceId": "fixture-instance"}

    with pytest.raises(BackendConnectionError) as error:
        OperationWorkflows()._ops_job_evidence(
            api, "job_execution_evidence_get", {"target": target, "sections": ["job-graph"]},
        )

    assert api.read.call_count == len(responses)
    assert error.value.to_payload().context == {
        "action": action, "requestId": request_id, "provider": "MaxCompute", "region": "cn-shanghai",
    }


def test_storage_estimate_requires_verified_read_only_source(monkeypatch):
    from maxc_cli.workflows.operation_details import read_details

    request = {"section": "estimate-summary", "project": "fixture",
               "dayToLowFrequency": 30, "dayToLongTerm": 90}
    api = SimpleNamespace(region="cn-shanghai", read=Mock(return_value={"data": {"date": "20261203"}}),
                          provenance=Mock(return_value={}))
    monkeypatch.delenv("MAXCOMPUTE_STORAGE_ESTIMATE_LOOKUP_ONLY_SUPPORTED", raising=False)
    with pytest.raises(FeatureUnavailableError):
        read_details(api, "storage_details_get", request)
    api.read.assert_not_called()

    monkeypatch.setenv("MAXCOMPUTE_STORAGE_ESTIMATE_LOOKUP_ONLY_SUPPORTED", "1")
    result = read_details(api, "storage_details_get", request)
    assert result["value"] == {"date": "20261203"}
    assert api.read.call_args.kwargs["query"] == {
        "dayToLowFrequency": 30, "dayToLongTerm": 90, "lookupOnly": True,
    }


def test_replication_detail_can_read_the_exact_project_without_inventing_a_region():
    from maxc_cli.workflows.operation_details import read_details

    project = "fixture"
    detail = {"projectName": project, "region": "cn-shanghai", "backupRegion": "cn-hangzhou"}
    api = SimpleNamespace(region="cn-shanghai", read=Mock(return_value={"data": detail}),
                          provenance=Mock(return_value={"requestId": "read-fixture"}))
    request = {"section": "replication", "project": project}
    result = read_details(api, "resilience_get", request)

    assert api.read.call_args.args == ("GetCrossRegionReplication", "/api/v1/crossRegionReplications/fixture")
    assert api.read.call_args.kwargs["query"] == {}
    assert result["value"] == detail
    assert result["provenance"]["requestId"] == "read-fixture"

    with pytest.raises(BackendConnectionError):
        read_details(api, "resilience_get", {**request, "backupRegion": "cn-beijing"})


def test_replication_partition_read_preserves_exact_scope_and_source_request_id():
    from maxc_cli.workflows.operation_details import read_details

    api = SimpleNamespace(region="cn-shanghai", read=Mock(), provenance=Mock(return_value={"requestId": "source-id"}))
    target = {"section": "replication-partitions", "project": "target", "table": "events",
              "backupRegion": "cn-hangzhou", "schema": "lake", "partitionName": "ds=20261202/region=cn"}
    api.read.return_value = {"data": {"crossRegionRepPartitions": []}}
    empty = read_details(api, "resilience_get", target)
    assert empty["value"] == {"crossRegionRepPartitions": []}
    assert empty["coverage"]["sourceFieldPresent"] is True
    assert api.read.call_args.args == (
        "ListCrossRegionRepPartitions", "/api/v1/crossRegionReplications/target/events/partitions",
    )
    assert api.read.call_args.kwargs["query"] == {
        "backupRegion": "cn-hangzhou", "schemaName": "lake", "partitionName": "ds=20261202/region=cn",
        "pageNumber": 1, "pageSize": 20,
    }
    api.read.return_value = {"data": None, "requestId": "source-id"}
    unavailable = read_details(api, "resilience_get", target)
    assert unavailable["value"] is None
    assert unavailable["coverage"]["sourceFieldPresent"] is False
    assert unavailable["provenance"]["requestId"] == "source-id"
    api.read.return_value = {"data": {"totalCount": 30}, "requestId": "source-id"}
    missing_collection = read_details(api, "resilience_get", target)
    assert missing_collection["coverage"]["sourceFieldPresent"] is False
    assert missing_collection["nextCursor"] is None
    api.read.return_value = {"data": {"crossRegionRepPartitions": "invalid"}}
    with pytest.raises(BackendConnectionError):
        read_details(api, "resilience_get", target)
    with pytest.raises(ValidationError):
        read_details(api, "resilience_get", {"section": "replication-trends", "project": "target",
                                            "backupRegion": "cn-hangzhou", "startDate": "2026-12-03", "endDate": "2026-12-02"})


def test_agent_schedule_reads_safe_list_without_system_initialization_filter():
    from maxc_cli.workflows.operation_details import read_agent_schedule

    api = SimpleNamespace(region="cn-shanghai", read=Mock(), provenance=Mock(return_value={}))
    task = {"taskId": "fixture", "taskName": "daily", "taskContent": "private prompt"}
    api.read.return_value = {"data": [task, {"taskId": "another"}]}
    result = read_agent_schedule(api, {"section": "list", "limit": 1})
    assert api.read.call_args.kwargs["query"] == {}
    assert result["value"] == {"sourceCount": 2, "tasks": [{"taskId": "fixture", "taskName": "daily"}]}
    assert result["coverage"]["truncated"]
    with pytest.raises(ValidationError):
        read_agent_schedule(api, {"section": "list", "taskType": "system"})

    api.read.return_value = {"data": task}
    assert read_agent_schedule(api, {"section": "detail", "taskId": "fixture"})["value"] == task
    assert api.read.call_args.kwargs["query"] == {"taskId": "fixture"}


def test_agent_schedule_execution_history_binds_task_and_preserves_source_order():
    from maxc_cli.workflows.operation_details import read_agent_schedule

    api = SimpleNamespace(region="cn-shanghai", read=Mock(), provenance=Mock(return_value={}))
    api.read.return_value = {"data": [
        {"taskId": "fixture", "executionId": "newest", "triggerType": "manual",
         "executionStatus": "failed", "resultSummary": "private task output"},
        {"taskId": "fixture", "executionId": "older"},
    ]}
    target = {"section": "executions", "taskId": "fixture", "limit": 1}
    result = read_agent_schedule(api, target)
    assert api.read.call_args.args == ("ListTimeTaskExecution", "/api/v1/maxagent/timeTaskExecution/list")
    assert api.read.call_args.kwargs["query"] == {"taskId": "fixture"}
    assert result["coverage"]["truncated"]
    assert result["value"] == {
        "executions": [{"taskId": "fixture", "executionId": "newest",
                        "triggerType": "manual", "executionStatus": "failed"}],
        "sourceCount": 2,
    }

    api.read.return_value = {"data": [{"taskId": "other", "executionId": "foreign"}]}
    with pytest.raises(BackendConnectionError):
        read_agent_schedule(api, target)


def test_tenant_binding_scope_preserves_source_subtype_and_cursor():
    from maxc_cli.exceptions import BackendConnectionError
    from maxc_cli.workflows.operation_details import read_details

    api = SimpleNamespace(region="cn-shanghai", read=Mock(), provenance=Mock(return_value={}))
    api.read.return_value = {"data": {"values": [{"name": "link", "project": "testproj", "type": "vpc"}], "marker": "next"}}
    request = {"section": "object", "name": "link", "type": "networklink", "page": {"limit": 1}}
    result = read_details(api, "tenant_binding_get", request)
    assert result["value"]["values"][0]["type"] == "vpc"
    assert api.read.call_args.kwargs["query"]["key"] == "tenant"
    assert result["nextCursor"]
    with pytest.raises(BackendConnectionError):
        read_details(api, "tenant_binding_get", {**request, "name": "unrelated"})


@pytest.mark.parametrize("connection_region, profile_region", [
    ("cn-chengdu", "cn-hangzhou"),
    ("cn-hangzhou", "cn-chengdu"),
])
def test_environment_endpoints_route_to_the_connection_region(monkeypatch, connection_region, profile_region):
    backend = OperationWorkflows()
    backend.config = SimpleNamespace(default_region=profile_region)
    backend.settings = {"region_name": connection_region}
    backend.client = SimpleNamespace(account=SimpleNamespace(access_id="fixture", secret_access_key="fixture"))
    sdk = Mock()
    sdk.return_value.call_api.return_value = {
        "body": {"data": {"region": connection_region}, "requestId": "fixture-region"},
    }
    monkeypatch.setattr("alibabacloud_tea_openapi.client.Client", sdk)
    monkeypatch.delenv("MAXC_OPS_MAXCOMPUTE_ENDPOINT", raising=False)

    result = backend.read_ops("environment_get", {"section": "endpoints"})

    config = sdk.call_args.args[0]
    params, request, _ = sdk.return_value.call_api.call_args.args
    assert config.endpoint == f"maxcompute.{connection_region}.aliyuncs.com"
    assert config.region_id == result["provenance"]["region"] == connection_region
    assert (params.action, params.pathname) == ("ListEndpointByRegion", "/api/v1/endpoints")
    assert request.query == {"region": connection_region}


def test_environment_endpoints_requires_a_connection_region(monkeypatch):
    backend = OperationWorkflows()
    backend.config = SimpleNamespace(default_region="cn-hangzhou")
    backend.settings = {"region_name": None}
    backend.client = SimpleNamespace(account=SimpleNamespace(access_id="fixture", secret_access_key="fixture"))
    sdk = Mock()
    sdk.return_value.call_api.return_value = {"body": {"data": {"region": "cn-hangzhou"}}}
    monkeypatch.setattr("alibabacloud_tea_openapi.client.Client", sdk)
    monkeypatch.delenv("MAXC_OPS_MAXCOMPUTE_ENDPOINT", raising=False)

    with pytest.raises(FeatureUnavailableError, match="MaxCompute connection region"):
        backend.read_ops("environment_get", {"section": "endpoints"})

    sdk.assert_not_called()


def test_environment_reads_keep_exact_network_image_and_region_scope():
    from maxc_cli.workflows.operation_details import read_details

    api = SimpleNamespace(region="cn-shanghai", read=Mock(), provenance=Mock(return_value={}))
    api.read.return_value = {"data": {"region": "cn-shanghai", "vpc": {}}}
    assert read_details(api, "environment_get", {"section": "endpoints"})["value"]["vpc"] == {}
    assert api.read.call_args.args == ("ListEndpointByRegion", "/api/v1/endpoints")
    assert api.read.call_args.kwargs["query"] == {"region": "cn-shanghai"}
    with pytest.raises(ValidationError):
        read_details(api, "environment_get", {"section": "endpoints", "region": "cn-hangzhou"})

    api.read.return_value = {"data": {"name": "link"}}
    result = read_details(api, "environment_get", {"section": "network-link", "networkLinkName": "link"})
    assert result["target"]["networkLinkName"] == "link"
    assert api.read.call_args.args == ("GetNetworkLink", "/api/v1/tenants/networklinks/link")

    api.read.return_value = {"data": {"dataList": [{"name": "fixture"}], "marker": "next"}}
    page = read_details(api, "environment_get", {"section": "images", "page": {"limit": 1}})
    assert page["nextCursor"]
    with pytest.raises(ValidationError):
        read_details(api, "environment_get", {"section": "builtin-images", "page": {"limit": 1, "cursor": page["nextCursor"]}})


def test_metering_instances_can_verify_an_exact_job():
    from maxc_cli.workflows.operation_details import read_metering

    response = {"data": {"totalCount": 1, "instanceComputeMetrics": [{"instanceId": "job1", "projectName": "bird"}]}}
    api = SimpleNamespace(region="cn-shanghai", read=Mock(return_value=response),
                          provenance=Mock(return_value={"requestId": "request"}))
    request = {"section": "instances", "project": "bird", "window": JOB_WINDOW, "instanceId": "job1"}
    result = read_metering(api, request)
    assert result["target"]["instanceId"] == api.read.call_args.kwargs["body"]["instanceId"] == "job1"
    assert result["value"] == response["data"]

    response["data"]["instanceComputeMetrics"][0]["instanceId"] = "other"
    with pytest.raises(BackendConnectionError) as err:
        read_metering(api, request)
    assert err.value.context["requestId"] == "request"
    with pytest.raises(ValidationError):
        read_metering(api, {**request, "section": "records"})


@pytest.mark.parametrize(("action", "message", "expected_error", "period", "code"), [
    ("ListJobMetric", "recent 1 hours data is not ready.", FeatureUnavailableError, 1, "ILLEGAL_ARGUMENT"),
    ("ListJobMetric", "recent 24 hours data is not ready.", FeatureUnavailableError, 24, "ILLEGAL_ARGUMENT"),
    ("GetJobInfo", "recent 1 hours data is not ready.", BackendConnectionError, None, "ILLEGAL_ARGUMENT"),
    ("QueryQuotaMetric", "cannot find quota, nickname: fixture", FeatureUnavailableError, None, "ILLEGAL_ARGUMENT"),
    ("QueryQuotaMetric", "invalid metric interval", BackendConnectionError, None, "ILLEGAL_ARGUMENT"),
    ("GetAutoMvDetail", "code: 400, cannot find auto mv, name: fixture", NotFoundError, None, "ILLEGAL_ARGUMENT"),
    ("GetAutoMvDetail", "invalid name", BackendConnectionError, None, "ILLEGAL_ARGUMENT"),
    ("ListAutoMv", "cannot find auto mv, name: fixture", BackendConnectionError, None, "ILLEGAL_ARGUMENT"),
    ("ListQuotasPlans", "schema", ValidationError, None, "QUOTA_PLAN_SCHEMA_INVALID"),
    ("GetQuota", "nickname", ValidationError, None, "QUOTA_UNKNOWN_NICKNAME"),
    ("GetQuotaSchedule", "invalid schedule", ValidationError, None, "ILLEGAL_REQUEST"),
    ("GetJobInfo", "invalid request", BackendConnectionError, None, "ILLEGAL_REQUEST"),
])
def test_ops_source_availability_keeps_its_error_context(monkeypatch, action, message, expected_error, period, code):
    backend = SimpleNamespace(
        settings={"region_name": "cn-shanghai"},
        client=SimpleNamespace(account=SimpleNamespace(access_id="fixture", secret_access_key="fixture")),
    )
    failure = RuntimeError(message)
    failure.status_code, failure.code, failure.message = 400, code, message
    failure.data = {"RequestId": "fixture-id"}
    sdk = Mock()
    sdk.return_value.call_api.side_effect = failure
    monkeypatch.setattr("alibabacloud_tea_openapi.client.Client", sdk)
    with pytest.raises(expected_error) as error:
        OperationSources(backend).read(action, "/api/v1/observations")
    context = {"action": action, "sourceCode": code, "httpStatus": 400, "requestId": "fixture-id"}
    if period:
        context["aggregationPeriodHours"] = period
    assert error.value.context == context


def test_quota_duplicate_is_an_explicit_rejection_with_the_source_code(monkeypatch):
    backend = SimpleNamespace(
        settings={"region_name": "cn-shanghai"},
        client=SimpleNamespace(account=SimpleNamespace(access_id="fixture", secret_access_key="fixture")),
    )
    failure = RuntimeError("duplicate")
    failure.status_code, failure.code = 400, "QUOTA_PLAN_DUPLICATE"
    failure.data = {"RequestId": "fixture-id"}
    sdk = Mock()
    sdk.return_value.call_api.side_effect = failure
    monkeypatch.setattr("alibabacloud_tea_openapi.client.Client", sdk)
    with pytest.raises(ValidationError, match="QUOTA_PLAN_DUPLICATE") as error:
        OperationSources(backend)._request("CreateQuotaPlan", "/plans", method="POST", write=True)
    assert error.value.context["requestId"] == "fixture-id"
    assert error.value.context["sourceCode"] == "QUOTA_PLAN_DUPLICATE"
    assert sdk.return_value.call_api.call_count == 1


@pytest.mark.parametrize(("body", "expected_id", "code"), [
    ({"success": False, "requestId": "body-id", "errorCode": "OBJECT_NOT_EXIST"}, "body-id", "OBJECT_NOT_EXIST"),
    ({"success": False}, "header-id", None),
    (None, "header-id", None),
])
def test_rejected_ops_response_preserves_the_source_receipt(monkeypatch, body, expected_id, code):
    backend = SimpleNamespace(
        settings={"region_name": "cn-shanghai"},
        client=SimpleNamespace(account=SimpleNamespace(access_id="fixture", secret_access_key="fixture")),
    )
    sdk = Mock()
    sdk.return_value.call_api.return_value = {"body": body, "headers": {"X-Acs-Request-Id": "header-id"}}
    monkeypatch.setattr("alibabacloud_tea_openapi.client.Client", sdk)
    monkeypatch.delenv("MAXCOMPUTE_OPENAPI_ENDPOINT", raising=False)
    monkeypatch.delenv("MAXC_OPS_MAXCOMPUTE_ENDPOINT", raising=False)
    with pytest.raises(BackendConnectionError) as error:
        OperationSources(backend).read("GetTaskType", "/api/v1/inner/logview/taskType")
    assert error.value.context == {
        "action": "GetTaskType", "requestId": expected_id, "provider": "maxcompute", "region": "cn-shanghai",
        "host": "maxcompute.cn-shanghai.aliyuncs.com",
        **({"sourceCode": code} if code else {}),
    }


@pytest.mark.parametrize(("operation", "payload", "action", "path", "query"), [
    ("auto_cluster_details_get", {"section": "utility", "project": "bird"},
     "GetAutoClusterUtilityByProject", "/api/v1/projects/bird/autoCluster/utility", {}),
    ("auto_cluster_details_get", {"section": "tenant-utility"},
     "GetAutoClusterUtility", "/api/v1/projects/autoCluster/utility", {}),
    ("mv_details_get", {"section": "auto-utility", "project": "bird", "from": "20261125", "to": "20261201"},
     "GetAutoMvUtilityByProject", "/api/v2/projects/bird/autoMv/utility", {"from": "20261125", "to": "20261201"}),
    ("mv_details_get", {"section": "tenant-auto-utility", "from": "20261125", "to": "20261201"},
     "GetAutoMvUtility", "/api/v2/projects/autoMv/utility", {"from": "20261125", "to": "20261201"}),
])
@pytest.mark.parametrize(("data", "status", "source_present"), [
    (None, "not_returned", False),
    ({"savedCu": 12}, "available", True),
])
def test_current_utility_distinguishes_no_data_from_a_returned_object(
        operation, payload, action, path, query, data, status, source_present):
    from maxc_cli.workflows.operation_details import read_details

    api = SimpleNamespace(
        region="cn-shanghai",
        read=Mock(return_value={"data": data, "requestId": "fixture-id"}),
        provenance=Mock(return_value={"requestId": "fixture-id"}),
    )
    receipt = read_details(api, operation, payload)
    assert receipt["value"] is data
    assert receipt["status"] == status
    assert receipt["coverage"]["sourceFieldPresent"] is source_present
    assert receipt["provenance"] == {"requestId": "fixture-id"}
    api.read.assert_called_once_with(action, path, method="GET", query=query, body=None)


def test_current_utility_rejects_a_non_object_result():
    from maxc_cli.workflows.operation_details import read_details

    api = SimpleNamespace(
        region="cn-shanghai",
        read=Mock(return_value={"data": [], "requestId": "fixture-id"}),
        provenance=Mock(return_value={"requestId": "fixture-id"}),
    )
    with pytest.raises(BackendConnectionError):
        read_details(api, "auto_cluster_details_get", {"section": "tenant-utility"})


def test_current_utility_preserves_real_source_failures():
    from maxc_cli.workflows.operation_details import read_details

    api = SimpleNamespace(
        region="cn-shanghai",
        read=Mock(side_effect=NotFoundError("source HTTP 404")),
        provenance=Mock(),
    )
    with pytest.raises(NotFoundError, match="source HTTP 404"):
        read_details(api, "auto_cluster_details_get", {"section": "tenant-utility"})


def test_unusable_ops_details_keep_the_source_request_id():
    from maxc_cli.workflows.operation_details import read_details

    api = OperationSources(SimpleNamespace(settings={"region_name": "cn-shanghai"}))
    api.read = Mock(return_value={"data": 123, "requestId": "fixture-id"})
    with pytest.raises(BackendConnectionError) as error:
        read_details(api, "mv_details_get", {
            "section": "auto-utility", "project": "bird", "from": "20261125", "to": "20261201",
        })
    assert error.value.context == {"action": "GetAutoMvUtilityByProject", "requestId": "fixture-id"}


def test_source_details_bind_routes_and_continue_only_the_same_read():
    response = {"data": {"totalCount": 2, "instanceComputeMetrics": []}, "requestId": "request"}
    api = SimpleNamespace(region="cn-shanghai", read=Mock(return_value=response),
                          provenance=Mock(return_value={"requestId": "request"}))
    from maxc_cli.workflows.operation_details import (
        read_details,
        read_metering,
        read_storage_trend,
        read_tunnel_detail,
    )

    request = {"section": "instances", "project": "bird", "window": JOB_WINDOW, "page": {"limit": 1}}
    first = read_metering(api, request)
    assert first["nextCursor"]
    action, route = api.read.call_args.args
    options = api.read.call_args.kwargs
    assert (action, route) == ("ListComputeMetricsByInstance", "/api/v1/computeMetrics/listByInstance")
    assert options["query"] == {}
    assert options["body"]["projectNames"] == ["bird"]
    assert options["body"]["pageNumber"] == 1
    request["page"]["cursor"] = first["nextCursor"]
    read_metering(api, request)
    assert api.read.call_args.kwargs["body"]["pageNumber"] == 2
    with pytest.raises(ValidationError):
        read_metering(api, {**request, "project": "other"})

    read_tunnel_detail(api, {"metric": "request_detail", "window": JOB_WINDOW, "project": "bird",
                            "quota": {"name": "child", "parent": {"name": "parent"}}})
    options = api.read.call_args.kwargs
    assert options["query"]["startTime"] == JOB_TIMESTAMP - 300
    assert options["body"]["quotaNickname"] == "parent#child"
    read_storage_trend(api, {"project": "bird", "metric": "size", "window": JOB_WINDOW,
                            "types": ["standardStorage"]})
    assert api.read.call_args.args == ("QueryStorageMetric", "/api/v1/observations/storage/summary")
    assert api.read.call_args.kwargs["body"]["typeList"] == ["standardStorage"]
    for section, action, filters in (
        ("table", "GetAutoClusterInfo", {"sinceCreated": False}),
        ("suggestion", "GetAutoClusterSuggestion", {"date": "20261124"}),
    ):
        read_details(api, "auto_cluster_details_get", {
            "section": section, "project": "bird", "schema": "nondefault", "table": "events",
            **filters,
        })
        assert api.read.call_args.args[0] == action
        assert api.read.call_args.kwargs["query"] == {"schema": "nondefault", **filters}
    for section, action, filters in (
        ("jobs", "ListAutoClusterJobInfo", {"sinceCreated": False}),
        ("suggestion-jobs", "ListAutoClusterSuggestionJobInfo", {"date": "20261124"}),
    ):
        read_details(api, "auto_cluster_details_get", {
            "section": section, "project": "bird", "schema": "nondefault", "table": "events",
            "page": {"limit": 2}, **filters,
        })
        assert api.read.call_args.args[0] == action
        assert api.read.call_args.kwargs["query"] == {
            "schema": "nondefault", "pageNumber": 1, "pageSize": 2, **filters,
        }
    role_object = {"section": "role-object-acl", "project": "bird", "roleName": "analyst",
                   "objectType": "table", "objectName": "nondefault.events"}
    read_details(api, "audit_details_get", role_object)
    assert api.read.call_args.args == ("GetRoleAclOnObject", "/api/v1/projects/bird/roles/analyst/acl")
    assert api.read.call_args.kwargs["query"] == {"objectName": "nondefault.events", "objectType": "table"}
    with pytest.raises(ValidationError, match="a supported role ACL object type"):
        read_details(api, "audit_details_get", {**role_object, "objectType": "unsupported"})
    read_details(api, "quota_details_get", {"section": "routing-rules", "quotaPath": "parent#child"})
    assert api.read.call_args.kwargs["query"]["quotaPath"] == "parent#child"
    nickname = "默认后付费Quota_p#默认后付费Quota"
    read_details(api, "quota_details_get", {"section": "routing-rules", "quotaPath": nickname})
    assert api.read.call_args.kwargs["query"]["quotaPath"] == nickname
    for bad in ("#child", "parent#", "parent#child#extra", "parent#../child", "parent#%23", "parent#.."):
        with pytest.raises(ValidationError):
            read_details(api, "quota_details_get", {"section": "routing-rules", "quotaPath": bad})
    read_details(api, "mv_details_get", {"section": "auto-views", "project": "bird",
                                        "from": "2026-11-24", "to": "20261125"})
    assert api.read.call_args.kwargs["query"]["from"] == "20261124"
    assert api.read.call_args.kwargs["query"]["to"] == "20261125"
    trend = {"section": "auto-trend", "project": "bird", "from": "2026-11-24",
             "to": "20261125", "type": "savedCu", "isAccumulate": False}
    read_details(api, "mv_details_get", trend)
    assert api.read.call_args.args == ("GetAutoMvUtilityTrendByProject", "/api/v2/projects/bird/autoMv/trend")
    assert api.read.call_args.kwargs["query"] == {
        "from": "20261124", "to": "20261125", "type": "savedCu", "isAccumulate": False,
    }
    with pytest.raises(ValidationError, match="AutoMV trend metric"):
        read_details(api, "mv_details_get", {**trend, "type": "day"})
    read_details(api, "mv_details_get", {"section": "utility", "project": "bird", "sinceCreated": False})
    assert api.read.call_args.args == (
        "GetMaterializedViewsUtilityByProject", "/api/v2/projects/bird/materializedViewsUtility",
    )
    assert api.read.call_args.kwargs["query"] == {"sinceCreated": False}
    read_details(api, "mv_details_get", {"section": "tenant-utility", "sinceCreated": True})
    assert api.read.call_args.args == (
        "GetMaterializedViewsUtility", "/api/v2/projects/materializedViewsUtility",
    )
    with pytest.raises(ValidationError):
        read_details(api, "mv_details_get", {"section": "tenant-utility", "project": "bird", "sinceCreated": True})
    with pytest.raises(ValidationError):
        read_details(api, "audit_details_get", {"section": "role-members", "project": "bird", "roleName": "../role"})


@pytest.mark.parametrize(("aggregation", "suffix", "rows"), [
    ("date", "Date", []),
    ("type", "Type", [{"storageType": "STANDARD"}]),
])
def test_storage_aggregates_preserve_scope_and_missing_metrics(aggregation, suffix, rows):
    from maxc_cli.workflows.operation_details import read_storage_trend

    api = SimpleNamespace(read=Mock(return_value={"data": rows, "requestId": "request"}),
                          provenance=Mock(return_value={"requestId": "request"}))
    request = {"project": "bird", "metric": "size", "window": JOB_WINDOW, "aggregation": aggregation}
    result = read_storage_trend(api, request)
    api.read.assert_called_once_with(
        f"SumStorageMetricsBy{suffix}", f"/api/v1/storageMetrics/sumBy{suffix}",
        method="POST", query={},
        body={"projectNames": ["bird"], "startDate": (JOB_TIMESTAMP - 300) * 1000,
              "endDate": (JOB_TIMESTAMP + 3300) * 1000, "statsType": "STORAGE_TYPE"},
    )
    assert result["value"] == rows
    assert result["coverage"] == {"complete": False}
    with pytest.raises(ValidationError):
        read_storage_trend(api, {**request, "types": ["standardStorage"]})


def test_tenant_settings_bind_only_the_current_caller():
    from maxc_cli.workflows.operation_details import read_details

    request = {"section": "tenant-settings"}
    api = SimpleNamespace(read=Mock(return_value={"data": {"httpAccess": False}}), provenance=Mock(),
                          region="cn-shanghai")
    assert read_details(api, "audit_details_get", request)["value"] == {"httpAccess": False}
    api.read.assert_called_once_with("GetTenantSetting", "/api/v1/tenants/settings",
                                     method="GET", query={}, body=None)
    with pytest.raises(ValidationError):
        read_details(api, "audit_details_get", {**request, "tenantId": "tenant-override"})
    api.read.return_value = {"data": {"httpAccess": "false"}}
    with pytest.raises(BackendConnectionError):
        read_details(api, "audit_details_get", request)


def test_tenant_role_inventory_and_single_account_use_separate_scoped_sources():
    from maxc_cli.workflows.operation_details import read_details

    roles = {"roles": [{"name": "admin", "type": "admin"}]}
    user = {"accountId": "1234", "accountType": "customer"}
    api = SimpleNamespace(read=Mock(side_effect=[{"data": roles}, {"data": user}, {"data": {"accountId": "4567"}}]),
                          provenance=Mock(), region="cn-shanghai")
    assert read_details(api, "audit_details_get", {"section": "tenant-role-inventory"})["value"] == roles
    api.read.assert_called_once_with("ListAllTenantRoles", "/api/v1/tenants/roles",
                                     method="GET", query={}, body=None)
    request = {"section": "tenant-user", "accountId": "1234"}
    assert read_details(api, "audit_details_get", request)["value"] == user
    assert api.read.call_args.args == ("GetTenantUser", "/api/v1/tenants/user")
    assert api.read.call_args.kwargs["query"] == {"accountId": "1234"}
    with pytest.raises(ValidationError):
        read_details(api, "audit_details_get", {**request, "tenantId": "other"})
    with pytest.raises(BackendConnectionError):
        read_details(api, "audit_details_get", request)


def test_hgraph_plan_runs_without_cloud_or_config(tmp_path, monkeypatch):
    request = {
        "user_input": {
            "base_table": "bird.default.embeddings", "base_vector_col": "embedding", "base_id_col": "id",
            "query_table": "bird.default.query_vectors", "query_vector_col": "embedding", "query_id_col": "id",
            "distance_type": "cosine", "topK": 10,
            "base_table_ddl": ("CREATE TABLE bird.default.embeddings (id BIGINT, embedding ARRAY<FLOAT>) "
                               "STORED AS ALIORC TBLPROPERTIES ('transactional'='true','table.format.version'='2')"),
        },
        "data_probe": {"base_rows": 1000000, "dim": 128},
        "draft_context": {"shadow_table": "bird.default.embedding_demo", "index_name": "demo_hgraph"},
    }
    monkeypatch.setattr("maxc_cli.app.OdpsBackend", Mock(side_effect=AssertionError("No cloud client needed")))
    monkeypatch.setattr("sys.stdin", StringIO(json.dumps(request)))
    output = StringIO()
    assert run(["optimize", "vector-index", "plan", "--stdin", "--json"], cwd=tmp_path, stdout=output) == 0
    data = json.loads(output.getvalue())["data"]
    assert data["engine"]["version"] == "0.4.3"
    assert data["recommendation"]["ef_search"] >= 10
    assert data["recommendation"]["ef_construction"] >= data["recommendation"]["max_degree"]
    assert "demo_hgraph" in json.dumps(data["sql_draft"])


def test_quota_job_list_validates_source_status_and_type_filters_and_binds_the_cursor():
    job = {"instanceId": "job-1", "project": "bird", "region": "cn-shanghai", "status": "running",
           "jobType": "SQL", "submittedAtTime": JOB_TIMESTAMP, "quotaNickname": "fixture"}
    page = {"pageNumber": 1, "pageSize": 1, "totalCount": 2, "jobInfoList": [job]}
    api = SimpleNamespace(region="cn-shanghai", maxcompute=Mock(return_value=(page, {"action": "ListJobInfos"})))
    args = {"project": "bird", "quota": {"name": "fixture"}, "window": JOB_WINDOW,
            "filters": {"status": "running", "jobType": "SQL"},
            "page": {"limit": 1}}
    backend = OperationWorkflows()
    result = backend._ops_jobs(api, "job_runs_list", args)
    assert api.maxcompute.call_args.kwargs["body"]["statusList"] == ["running"]
    assert api.maxcompute.call_args.kwargs["body"]["typeList"] == ["SQL"]
    assert result["filters"] == args["filters"]
    assert result["runs"][0]["jobType"] == "SQL"
    with pytest.raises(ValidationError):
        backend._ops_jobs(api, "job_runs_list", {**args, "filters": {"status": "failed"},
                        "page": {"limit": 1, "cursor": result["nextCursor"]}})
    api.maxcompute.assert_called_once()
    job["status"] = "failed"
    with pytest.raises(BackendConnectionError):
        backend._ops_jobs(api, "job_runs_list", args)


@pytest.mark.parametrize("argv,request_json,action,source_result", [
    (["job", "count"], {"scope": "principal", "source": "observation", "window": JOB_WINDOW},
     "GetJobCount", {"data": 3}),
    (["permission", "audit", "project"], {"projects": ["bird"], "dimensions": ["trusted"]},
     "GetTrustedProjects", {"data": []}),
])
def test_scoped_ops_commands_do_not_require_a_default_project(tmp_path, monkeypatch, argv, request_json, action, source_result):
    for variable in ODPS_ENV_ALIASES["project"]:
        monkeypatch.delenv(variable, raising=False)
    config = tmp_path / "maxc.json"
    config.write_text(json.dumps({
        "default_region": "cn-shanghai",
        "state_dir": str(tmp_path / "state"),
        "auth": {"provider": "access_key", "access_id": "test-id", "secret_access_key": "test-key",
                 "endpoint": "https://service.cn-shanghai.maxcompute.aliyun.com/api"},
    }))
    captured = Mock(return_value=source_result)
    monkeypatch.setattr(OperationSources, "read", captured)
    monkeypatch.setattr("sys.stdin", StringIO(json.dumps(request_json)))
    output = StringIO()
    assert run(["--config", str(config), *argv, "--stdin", "--json"], cwd=tmp_path, stdout=output) == 0
    assert json.loads(output.getvalue())["status"] == "success"
    assert all(call.args[0] == action for call in captured.call_args_list)
    captured.assert_called()

    data_output = StringIO()
    assert run(["--config", str(config), "catalog", "table", "list", "--json"], cwd=tmp_path, stdout=data_output) != 0
    assert json.loads(data_output.getvalue())["error"]["context"]["missing_fields"] == ["project"]


@pytest.mark.parametrize("use_anchor", [False, True])
def test_job_list_warns_when_quota_or_anchor_uses_the_observation_index(tmp_path, monkeypatch, use_anchor):
    for variable in ODPS_ENV_ALIASES["project"]:
        monkeypatch.delenv(variable, raising=False)
    config = tmp_path / "maxc.json"
    config.write_text(json.dumps({
        "default_region": "cn-shanghai",
        "state_dir": str(tmp_path / "state"),
        "auth": {"provider": "access_key", "access_id": "test-id", "secret_access_key": "test-key",
                 "endpoint": "https://service.cn-shanghai.maxcompute.aliyun.com/api"},
    }))
    reply = {"data": {"pageNumber": 1, "pageSize": 50, "totalCount": 0, "jobInfoList": []}}
    native = Mock(side_effect=AssertionError("Do not read FE for an observation-only scope"))
    monkeypatch.setattr("maxc_cli.bootstrap.OdpsBackend.list_job_runs", native)
    request = {"window": JOB_WINDOW}
    if use_anchor:
        target = {"project": "bird", "instanceId": "job-1"}
        request["anchor"] = target
        remote = Mock(side_effect=[{"data": {**target, "region": "cn-shanghai", "signature": "fixture"}}, reply])
        expected_actions = ["GetJobInfo", "ListJobInfos"]
    else:
        request["quota"] = {"name": "fixture"}
        remote = Mock(return_value=reply)
        expected_actions = ["ListJobInfos"]
    monkeypatch.setattr(OperationSources, "read", remote)
    monkeypatch.setattr("sys.stdin", StringIO(json.dumps(request)))
    output = StringIO()
    assert run(["--config", str(config), "job", "list", "--stdin", "--json"], cwd=tmp_path, stdout=output) == 0
    result = json.loads(output.getvalue())
    assert result["data"]["provenance"]["action"] == "ListJobInfos"
    assert "observation index" in result["agent_hints"]["warnings"][0]
    assert [call.args[0] for call in remote.call_args_list] == expected_actions
    native.assert_not_called()


def test_project_inventory_does_not_require_a_default_project(tmp_path, monkeypatch):
    for variable in ODPS_ENV_ALIASES["project"]:
        monkeypatch.delenv(variable, raising=False)
    config = tmp_path / "maxc.json"
    config.write_text(json.dumps({
        "default_region": "cn-shanghai",
        "state_dir": str(tmp_path / "state"),
        "auth": {"provider": "access_key", "access_id": "test-id", "secret_access_key": "test-key",
                 "endpoint": "https://service.cn-shanghai.maxcompute.aliyun.com/api"},
    }))
    list_projects = Mock(return_value=[{"name": "bird"}])
    monkeypatch.setattr("maxc_cli.bootstrap.OdpsBackend.list_projects", list_projects)

    output = StringIO()
    assert run(["--config", str(config), "project", "list", "--json"], cwd=tmp_path, stdout=output) == 0
    assert json.loads(output.getvalue())["data"]["projects"] == [{"name": "bird"}]
    list_projects.assert_called_once_with()

    scoped = StringIO()
    assert run(["--config", str(config), "catalog", "table", "list", "--json"], cwd=tmp_path, stdout=scoped) != 0
    assert json.loads(scoped.getvalue())["error"]["context"]["missing_fields"] == ["project"]


def test_projectless_quota_reads_use_the_authenticated_tenant():
    quota = SimpleNamespace(
        nickname="test_quota", region_id="cn-shanghai", tenant_id="tenant-1", reload=Mock(),
        id="q1", name="test_quota", resource_system_type=SimpleNamespace(value="FUXI_VW"),
        status=None, parent_id=None, parent_name=None, parent_nickname=None, cluster=None,
        cpu=2, min_cpu=None, adhoc_cpu=None,
    )
    backend = OperationWorkflows()
    backend.client = SimpleNamespace(
        project=None, default_tenant=SimpleNamespace(tenant_id="tenant-1"),
        get_quota=Mock(return_value=quota), quotas=SimpleNamespace(iterate=Mock(return_value=iter([quota]))),
    )
    api = SimpleNamespace(region="cn-shanghai", provenance=Mock(return_value={"action": "source"}))

    detail = backend._ops_quota(api, "quota_config_get", {"quota": {"name": "test_quota"}})
    assert detail["basic"]["nickname"] == "test_quota"
    backend.client.get_quota.assert_called_once_with("test_quota", region_id="cn-shanghai", tenant_id="tenant-1")

    listing = backend._ops_quota(api, "quota_list", {"page": {"limit": 2}})
    assert [item["nickname"] for item in listing["quotas"]] == ["test_quota"]
    backend.client.quotas.iterate.assert_called_once_with(region_id="cn-shanghai", tenant="tenant-1")

    quota.tenant_id = "different-tenant"
    with pytest.raises(BackendConnectionError):
        backend._quota_fe(api, {"name": "test_quota"})
    backend.client.quotas.iterate.return_value = iter([quota])
    with pytest.raises(BackendConnectionError):
        backend._ops_quota(api, "quota_list", {"page": {"limit": 2}})
    backend.client.default_tenant.tenant_id = None
    with pytest.raises(FeatureUnavailableError):
        backend._quota_fe(api, {"name": "test_quota"})
    backend.client.project = "bird"
    assert backend._quota_tenant_id() is None


def test_quota_regional_detail_keeps_source_units_and_checks_child_scope():
    backend = OperationWorkflows()
    child = {"nickName": "child", "id": "2", "parentId": "1", "tenantId": "own-tenant", "regionId": "cn-shanghai"}
    payload = {
        "nickName": "root", "id": "1", "name": "root-name", "type": "FUXI_OFFLINE",
        "tenantId": "own-tenant", "regionId": "cn-shanghai", "billingPolicy": {"billingMethod": "subscription"},
        "parameter": {"minCU": 0, "maxCU": 10}, "subQuotaInfoList": [child],
    }
    api = SimpleNamespace(region="cn-shanghai", maxcompute=Mock(return_value=(payload, {"requestId": "detail-id"})))
    request = {"quota": {"name": "root"}, "sections": ["detail"]}

    reply = backend._ops_quota(api, "quota_config_get", request)

    api.maxcompute.assert_called_once_with("QueryQuota", "/api/v1/quotas/root/query")
    assert reply["detail"]["billingPolicy"] == {"billingMethod": "subscription"}
    assert reply["detail"]["parameter"] == {"minCU": 0, "maxCU": 10}
    assert reply["detail"]["subQuotaInfoList"][0]["nickName"] == "child"
    assert reply["provenance"]["requestId"] == "detail-id"
    child["tenantId"] = "other-tenant"
    with pytest.raises(BackendConnectionError, match="outside the exact Quota scope"):
        backend._ops_quota(api, "quota_config_get", request)


def _shared_tunnel_metric_source(labels):
    def read(action, path, **kwargs):
        assert action == "QueryTunnelMetric"
        metric = path.rsplit("/", 1)[-1]
        return {"name": metric, "period": 300, "metrics": [
            {"metric": labels, "values": [[JOB_TIMESTAMP, 17]]},
        ]}, {"provider": "MaxCompute", "action": action, "region": "cn-shanghai"}

    return SimpleNamespace(region="cn-shanghai", maxcompute=Mock(side_effect=read))


def _shared_tunnel_metric_request(metrics):
    return {"quota": {"kind": "quota", "name": "default"}, "window": JOB_WINDOW,
            "metrics": metrics, "grain": "timeseries"}


def test_shared_tunnel_metrics_without_project_verify_authenticated_tenant_and_region():
    backend = OperationWorkflows()
    backend.client = SimpleNamespace(default_tenant=SimpleNamespace(tenant_id="tenant-1"))
    api = _shared_tunnel_metric_source({"tenant": "tenant-1", "region": "cn-shanghai", "quota": "default"})
    result = backend._ops_metrics(api, "tunnel_metrics_query", _shared_tunnel_metric_request(["throughput", "request"]))
    assert [item["metric"] for item in result["series"]] == ["throughput", "request"]
    assert all(item["samples"] == [[JOB_TIMESTAMP, 17]] for item in result["series"])
    assert all(call.kwargs["body"] == {"quotaNickname": "default", "groupList": ["quota"]}
               for call in api.maxcompute.call_args_list)
    assert result["coverage"]["complete"] is False


def test_tunnel_summary_preserves_observed_sample_extrema_and_incomplete_coverage():
    backend = OperationWorkflows()
    backend.client = SimpleNamespace(default_tenant=SimpleNamespace(tenant_id="tenant-1"))
    labels = {"tenant": "tenant-1", "region": "cn-shanghai", "quota": "default"}
    samples = [[JOB_TIMESTAMP, 9], [JOB_TIMESTAMP + 300, 2], [JOB_TIMESTAMP + 600, 15]]
    api = SimpleNamespace(region="cn-shanghai", maxcompute=Mock(return_value=(
        {"name": "throughput", "period": 300, "metrics": [{"metric": labels, "values": samples}]},
        {"provider": "MaxCompute", "action": "QueryTunnelMetric", "region": "cn-shanghai"},
    )))
    result = backend._ops_metrics(api, "tunnel_metrics_query", {
        **_shared_tunnel_metric_request(["throughput"]), "summary": True,
    })
    assert result["representation"] == "sample_summary"
    assert result["series"] == [{"metric": "throughput", "unit": None, "periodSeconds": 300,
        "sampleSummary": {"count": 3, "first": samples[0], "last": samples[2],
                          "min": samples[1], "max": samples[2], "bucketAggregation": "max",
                          "timestampUnit": "unix_seconds"}}]
    assert result["coverage"]["complete"] is False
    assert result["coverage"]["bucketMayCrossRequestedWindow"] is True


def test_tunnel_empty_summary_does_not_invent_zero_samples():
    backend = OperationWorkflows()
    backend.client = SimpleNamespace(default_tenant=SimpleNamespace(tenant_id="tenant-1"))
    labels = {"tenant": "tenant-1", "region": "cn-shanghai", "quota": "default"}
    api = SimpleNamespace(region="cn-shanghai", maxcompute=Mock(return_value=(
        {"name": "request", "period": 300, "metrics": [{"metric": labels, "values": []}]},
        {"provider": "MaxCompute", "action": "QueryTunnelMetric", "region": "cn-shanghai"},
    )))
    result = backend._ops_metrics(api, "tunnel_metrics_query", {
        **_shared_tunnel_metric_request(["request"]), "summary": True,
    })
    summary = result["series"][0]["sampleSummary"]
    assert summary["count"] == 0
    assert all(summary[name] is None for name in ("first", "last", "min", "max"))
    assert result["coverage"]["complete"] is False


@pytest.mark.parametrize("command", [("quota", "metrics"), ("data", "tunnel", "metrics")])
def test_summary_is_discoverable_in_metrics_help(capsys, command):
    with pytest.raises(SystemExit) as result:
        build_parser().parse_args([*command, "--help"])
    assert result.value.code == 0
    help_text = capsys.readouterr().out
    assert '"summary": true' in help_text
    assert "coverage is unchanged" in help_text


@pytest.mark.parametrize(("command", "operation"), [
    ("job.metrics", "job_metrics_query"),
    ("quota.metrics", "quota_metrics_query"),
    ("data.tunnel.metrics", "tunnel_metrics_query"),
    ("data.tunnel.detail", "tunnel_detail_get"),
])
def test_metrics_dispatch_by_resource(tmp_path, command, operation):
    payload = {"project": "analytics"}
    request = tmp_path / "request.json"
    request.write_text(json.dumps(payload))
    parser = build_parser()
    args = parser.parse_args([*command.split("."), "--file", str(request)])
    app = SimpleNamespace(ops_read=Mock(return_value=Envelope(command=command, status="success")))

    args.handler(app, args, StringIO())

    app.ops_read.assert_called_once_with(command, operation, payload)
    entry = next(item for item in _command_manifest(parser)["commands"] if item["command"] == command)
    assert not any(argument["name"] == "kind" for argument in entry["arguments"])
    assert any(effect["scope"] == "remote" and effect["kind"] == "read" for effect in entry["effects"])


@pytest.mark.parametrize("operation, value", [
    ("tunnel_metrics_query", "true"), ("tunnel_metrics_query", 1),
    ("tunnel_metrics_query", None), ("quota_metrics_query", "true"), ("job_metrics_query", False),
])
def test_metrics_summary_rejects_unsupported_types_and_sources(operation, value):
    backend = OperationWorkflows()
    api = _shared_tunnel_metric_source({"tenant": "tenant-1", "region": "cn-shanghai", "quota": "default"})
    with pytest.raises(ValidationError):
        backend._ops_metrics(api, operation, {**_shared_tunnel_metric_request(["request"]), "summary": value})
    api.maxcompute.assert_not_called()


def test_compute_quota_summary_keeps_source_metric_and_empty_sample_distinction():
    backend = OperationWorkflows()
    backend._quota_detail = Mock(return_value=({"name": "child"}, {}, "root"))
    cpu_samples = [[JOB_TIMESTAMP, 0], [JOB_TIMESTAMP + 60, 17]]
    api = SimpleNamespace(region="cn-shanghai", maxcompute=Mock(side_effect=[
        ({"name": "cpu", "period": 60, "metrics": [
            {"metric": {"type": "used", "unit": "Core"}, "values": cpu_samples},
        ]}, {"requestId": "cpu-id"}),
        ({"name": "memory", "period": 60, "metrics": [
            {"metric": {"type": "used", "unit": "GB"}, "values": []},
        ]}, {"requestId": "memory-id"}),
    ]))
    request = {"quota": {"kind": "quota", "name": "child", "parent": {"kind": "quota", "name": "root"}},
               "window": JOB_WINDOW, "grain": "minute", "metrics": ["cpu", "memory"], "summary": True}

    result = backend._ops_metrics(api, "quota_metrics_query", request)

    assert [call.kwargs["body"] for call in api.maxcompute.call_args_list] == [
        {"nickname": "root", "subQuotaNickname": "child", "interval": 60},
    ] * 2
    cpu, memory = result["series"]
    assert (cpu["sourceMetric"], cpu["metric"], cpu["unit"]) == ("cpu", "used", "Core")
    assert cpu["sampleSummary"] == {"count": 2, "first": cpu_samples[0], "last": cpu_samples[1],
                                    "min": cpu_samples[0], "max": cpu_samples[1],
                                    "bucketAggregation": "max", "timestampUnit": "unix_seconds"}
    assert (memory["sourceMetric"], memory["unit"], memory["sampleSummary"]["count"]) == ("memory", "GB", 0)
    assert memory["sampleSummary"]["max"] is None
    assert all("samples" not in item for item in result["series"])
    assert result["provenance"]["requestIds"] == ["cpu-id", "memory-id"]
    assert result["coverage"]["complete"] is False


@pytest.mark.parametrize("labels", [
    {"tenant": "another", "region": "cn-shanghai", "quota": "default"},
    {"tenant": "tenant-1", "region": "another", "quota": "default"},
    {"region": "cn-shanghai", "quota": "default"},
])
def test_shared_tunnel_metrics_reject_unverified_source_identity(labels):
    backend = OperationWorkflows()
    backend.client = SimpleNamespace(default_tenant=SimpleNamespace(tenant_id="tenant-1"))
    with pytest.raises(BackendConnectionError):
        backend._ops_metrics(_shared_tunnel_metric_source(labels), "tunnel_metrics_query",
                             _shared_tunnel_metric_request(["request"]))


def test_shared_tunnel_slot_max_needs_project_without_partial_metric_requests():
    backend = OperationWorkflows()
    backend.client = SimpleNamespace(default_tenant=SimpleNamespace(tenant_id="tenant-1"))
    api = _shared_tunnel_metric_source({"tenant": "tenant-1", "region": "cn-shanghai", "quota": "default"})
    with pytest.raises(ValidationError):
        backend._ops_metrics(api, "tunnel_metrics_query", _shared_tunnel_metric_request(["request", "slot_max"]))
    api.maxcompute.assert_not_called()


def test_shared_tunnel_metrics_without_tenant_do_not_call_source():
    backend = OperationWorkflows()
    backend.client = SimpleNamespace(default_tenant=SimpleNamespace(tenant_id=None))
    api = _shared_tunnel_metric_source({"tenant": "tenant-1", "region": "cn-shanghai", "quota": "default"})
    with pytest.raises(FeatureUnavailableError):
        backend._ops_metrics(api, "tunnel_metrics_query", _shared_tunnel_metric_request(["request"]))
    api.maxcompute.assert_not_called()


def test_shared_tunnel_project_scope_keeps_slot_max_and_project_validation():
    backend = OperationWorkflows()
    backend.describe_project = Mock()
    api = _shared_tunnel_metric_source({"project": "bird", "region": "cn-shanghai", "quota": "default"})
    request = {**_shared_tunnel_metric_request(["slot_max"]), "project": "bird"}
    result = backend._ops_metrics(api, "tunnel_metrics_query", request)
    backend.describe_project.assert_called_once_with("bird")
    assert api.maxcompute.call_args.kwargs["body"] == {
        "quotaNickname": "default", "groupList": ["quota", "project"], "project": "bird",
    }
    assert result["series"][0]["metric"] == "slot_max"


def test_nondefault_shared_tunnel_target_is_rejected():
    backend = OperationWorkflows()
    api = _shared_tunnel_metric_source({"tenant": "tenant-1", "region": "cn-shanghai", "quota": "default"})
    request = {**_shared_tunnel_metric_request(["request"]), "quota": {"name": "other"}}
    with pytest.raises(ValidationError):
        backend._ops_metrics(api, "tunnel_metrics_query", request)
    api.maxcompute.assert_not_called()


def test_projectless_metadata_batch_uses_explicit_project(tmp_path, monkeypatch):
    for variable in ODPS_ENV_ALIASES["project"]:
        monkeypatch.delenv(variable, raising=False)
    config = tmp_path / "maxc.json"
    config.write_text(json.dumps({
        "default_region": "cn-shanghai",
        "state_dir": str(tmp_path / "state"),
        "auth": {"provider": "access_key", "access_id": "test-id", "secret_access_key": "test-key",
                 "endpoint": "https://service.cn-shanghai.maxcompute.aliyun.com/api"},
    }))
    describe = Mock(return_value={"name": "bird", "region": "cn-shanghai"})
    monkeypatch.setattr("maxc_cli.bootstrap.OdpsBackend.describe_project", describe)
    request = {"targets": [{"kind": "project", "name": "bird"}], "sections": ["properties"]}
    monkeypatch.setattr("sys.stdin", StringIO(json.dumps(request)))
    output = StringIO()
    assert run(["--config", str(config), "catalog", "table", "describe", "--stdin", "--json"], cwd=tmp_path, stdout=output) == 0
    data = json.loads(output.getvalue())["data"]
    assert data["complete"] is True
    assert data["items"][0]["sections"]["properties"]["region"] == "cn-shanghai"
    describe.assert_called_once_with("bird")


def test_project_region_comes_from_the_reloaded_source():
    target = SimpleNamespace(name="bird", owner="owner", comment="", creation_time=None,
                             region_id="cn-shanghai", reload=Mock())
    backend = MetaMixin()
    backend.client = SimpleNamespace(get_project=Mock(return_value=target))
    result = backend.describe_project("bird")
    assert result["region"] == "cn-shanghai"
    backend.client.get_project.assert_called_once_with("bird")
    target.reload.assert_called_once_with()


def test_ranked_jobs_and_counts_use_source_metric_and_status():
    sample = {"instanceId": "job-1", "project": "bird", "region": "cn-shanghai", "jobOwner": "tester",
              "submittedAtTime": JOB_TIMESTAMP, "cuUsage": 45}
    api = SimpleNamespace(region="cn-shanghai", maxcompute=Mock(return_value=(
        {"pageNumber": 1, "pageSize": 5, "totalCount": 1, "jobInfoList": [sample]}, {"action": "ListJobInfos"},
    )), read=Mock(side_effect=[{"data": n} for n in (10, 2, 1)]), provenance=Mock(return_value={}))
    backend = OperationWorkflows()
    top = backend._ops_jobs(api, "job_top_list", {"scope": "principal", "window": JOB_WINDOW, "metric": "cpu"})
    assert api.maxcompute.call_args.kwargs["query"]["orderColumn"] == "cuUsage"
    assert top["runs"][0]["metricValue"] == 45 and top["runs"][0]["owner"] == "tester"
    result = backend._ops_job_count(api, "job_count", {
        "scope": "principal", "source": "observation", "window": JOB_WINDOW,
    })
    assert result["counts"] == {"terminated": 10, "failed": 2, "cancelled": 1}
    assert [call.kwargs["query"]["status"] for call in api.read.call_args_list] == ["terminated", "failed", "cancelled"]


def test_table_grants_use_an_exact_table_and_keep_uncovered_policy_dimensions():
    backend = OperationWorkflows()
    grant = {"ACL": {"role": ["Select"]}}
    backend.client = SimpleNamespace(execute_security_query=Mock(return_value=grant))
    api = SimpleNamespace(provenance=Mock(return_value={"action": "SHOW GRANTS ON TABLE"}))
    args = {"project": "bird", "schema": "default", "table": "orders"}
    result = backend._ops_table_grants(api, "table_grants_get", args)
    backend.client.execute_security_query.assert_called_once_with(
        "SHOW GRANTS ON TABLE `orders`", project="bird", schema="default", output_json=True,
    )
    assert result["target"] == args
    assert result["grants"] == grant
    assert result["coverage"]["projectPolicyComplete"] is False
    with pytest.raises(ValidationError):
        backend._ops_table_grants(api, "table_grants_get", {**args, "table": "a.*"})


def test_project_audit_preserves_project_order_and_dimension_errors():
    def inventory(action, path, **_):
        if action == "ListRoles":
            return {"roles": [{"name": "admin"}, {"name": "writer"}]}, {"action": action}
        assert action == "ListUsersByRole" and path.endswith("/roles/admin/users")
        if path.startswith("/api/v1/projects/denied/"):
            raise PermissionDeniedError("No access")
        return {"users": [{"name": "exact-name"}]}, {"action": action}

    api = SimpleNamespace(maxcompute=Mock(side_effect=inventory))
    backend = OperationWorkflows()
    result = backend._ops_project_audit(api, "project_audit_read", {
        "projects": ["bird", "denied"], "dimensions": ["roles", "privilegedRoleMembers"],
    })
    first, second = result["projects"]
    assert first["project"] == "bird" and second["project"] == "denied"
    assert first["dimensions"]["privilegedRoleMembers"]["roles"]["admin"]["rows"] == [{"name": "exact-name"}]
    assert second["dimensions"]["roles"]["status"] == "completed"
    second_members = second["dimensions"]["privilegedRoleMembers"]
    assert second_members["status"] == "partial"
    assert second_members["roles"]["admin"]["code"] == "PERMISSION_DENIED"
    assert result["coverage"]["allDimensionsCompleted"] is False
    assert api.maxcompute.call_count == 4


@pytest.mark.parametrize("schema", ["analytics", "default"])
def test_exact_resource_detail_validates_returned_schema(schema):
    from maxc_cli.workflows.operation_details import read_details

    action = "GetResourceInfo"
    path = "/api/v1/projects/fixture/resources/exact_resource.jar"
    api = Mock(region="cn-shanghai")
    value = {"name": "exact_resource.jar", "schema": schema, "type": "jar", "size": 0}
    api.read.return_value = {"data": value, "requestId": "source-request"}
    args = {"section": "resource", "project": "fixture", "resourceName": value["name"], "schemaName": schema}
    result = read_details(api, "catalog_details_get", args)
    api.read.assert_called_once_with(action, path, method="GET", query={"schemaName": schema}, body=None)
    assert result["target"] == args
    assert result["value"] == value
    api.read.return_value = {"data": {**value, "schema": "other"}, "requestId": "other-source"}
    with pytest.raises(BackendConnectionError, match="requested resource and Schema"):
        read_details(api, "catalog_details_get", args)


@pytest.mark.parametrize(("source", "status"), (
    ({}, "not_returned"),
    ({"storageCostInfoList": []}, "available"),
    ({"storageCostInfoList": [{"project": "bird", "size": 0, "unit": "B", "savedPrice": 0}]}, "available"),
))
def test_storage_recommendations_preserve_project_summary_presence_and_zero(source, status):
    backend = OperationWorkflows()
    args = {"scope": {"kind": "project", "name": "bird"}}
    origin = {"action": "GetStorageSuggestionSummaryByProject"}
    api = SimpleNamespace(maxcompute=Mock(side_effect=[({"date": "20261126", **source}, origin), ({}, origin)]))
    result = backend._ops_storage(api, "storage_recommendations_list", args)
    assert result == {
        **args, "date": "20261126", "summary": source.get("storageCostInfoList", []),
        "summaryStatus": status, "provenance": origin,
    }
    with pytest.raises(BackendConnectionError):
        backend._ops_storage(api, "storage_recommendations_list", args)


def test_snapshot_compares_request_and_usage_at_source_instant():
    sample = 1795755540
    row = {"instanceId": "job-1", "project": "bird", "region": "cn-shanghai", "snapshotTime": sample,
           "cpuUsage": 3, "cpuRequest": 8, "memoryUsage": 512, "memoryRequest": 1024}
    api = SimpleNamespace(region="cn-shanghai", maxcompute=Mock(return_value=(
        {"pageNumber": 1, "pageSize": 20, "totalCount": 1, "jobInfoList": [row]}, {"action": "ListJobSnapshotInfos"},
    )))
    result = OperationWorkflows()._ops_job_snapshot(api, "job_snapshot_list", {"project": "bird", "window": JOB_WINDOW})
    assert result["snapshots"][0]["snapshotTime"] == sample
    assert result["snapshots"][0]["cpuRequest"] == 8 and result["snapshots"][0]["cpuUsage"] == 3
    assert result["coverage"] == {"complete": False, "singleInstant": True}
    assert result["sourceWindow"] == {"startEpochSec": sample - 120, "endEpochSec": sample + 60}


def test_snapshot_quota_running_scope_checks_filters_and_source_rows():
    original = {"instanceId": "fixture-job", "project": "bird", "region": "cn-shanghai",
                "quotaNickname": "compute-test", "status": "Running", "snapshotTime": 1795755540,
                "cpuUsage": 3, "cpuRequest": 8, "memoryUsage": 512, "memoryRequest": 1024}
    api = SimpleNamespace(region="cn-shanghai", maxcompute=Mock())
    request = {"quota": {"kind": "quota", "name": "compute-test"}, "status": "running", "window": JOB_WINDOW}
    for change, succeeds in (({}, True), ({"quotaNickname": "other"}, False), ({"status": "Terminated"}, False)):
        api.maxcompute.return_value = (
            {"pageNumber": 1, "pageSize": 20, "totalCount": 1, "jobInfoList": [{**original, **change}]},
            {"action": "ListJobSnapshotInfos"},
        )
        if succeeds:
            result = OperationWorkflows()._ops_job_snapshot(api, "job_snapshot_list", request)
            assert result["snapshots"][0]["status"] == "Running"
            assert result["snapshots"][0]["quotaNickname"] == "compute-test"
            body = api.maxcompute.call_args.kwargs["body"]
            assert body["quotaNickname"] == "compute-test" and body["statusList"] == ["running"]
            assert "projectList" not in body
        else:
            with pytest.raises(BackendConnectionError):
                OperationWorkflows()._ops_job_snapshot(api, "job_snapshot_list", request)


def test_sql_ai_tuning_uses_private_single_read_and_preserves_missing_values():
    from maxc_cli.workflows.operation_details import read_sql_ai_tuning

    api = Mock(region="cn-shanghai")
    api.read.return_value = {
        "requestId": "source-receipt",
        "data": [
            {"rank": 1, "aiTuningSavedCuTotal": 0, "hasMissingSavedValue": False, "sql": "private"},
            {"rank": 2, "hasMissingSavedValue": True},
        ],
    }
    request = {"section": "top-jobs", "bizDate": "20261202", "limit": 2}
    result = read_sql_ai_tuning(api, request)
    api.read.assert_called_once_with(
        "ListSqlAiTuningTopJobs", "/api/v1/maxagent/sqlAiTuningTopJobs",
        query={"bizDate": "20261202", "limit": 2},
    )
    assert result["scope"] == "caller-account"
    assert result["rows"] == [
        {"rank": 1, "aiTuningSavedCuTotal": 0, "hasMissingSavedValue": False},
        {"rank": 2, "hasMissingSavedValue": True},
    ]
    api.provenance.assert_called_once_with("ListSqlAiTuningTopJobs", "source-receipt", service="MaxCompute")


@pytest.mark.parametrize(("section", "message", "expected_error"), [
    ("stats", "Tenant feature switch does not exist", FeatureUnavailableError),
    ("savings-ranking", "Tenant feature switch does not exist", FeatureUnavailableError),
    ("top-jobs", "Tenant feature switch does not exist", FeatureUnavailableError),
    ("stats", "The report does not exist", NotFoundError),
])
def test_sql_ai_tuning_guides_only_confirmed_missing_switch(monkeypatch, section, message, expected_error):
    from maxc_cli.workflows.operation_details import read_sql_ai_tuning

    backend = SimpleNamespace(
        settings={"region_name": "cn-shanghai"},
        client=SimpleNamespace(account=SimpleNamespace(access_id="fixture", secret_access_key="fixture")),
    )
    failure = RuntimeError(f"code: 404, {message} request id: fixture-id")
    failure.status_code = 404
    failure.code = "OBJECT_NOT_EXIST"
    failure.data = {"Message": message, "RequestId": "fixture-id"}
    sdk = Mock()
    sdk.return_value.call_api.side_effect = failure
    monkeypatch.setattr("alibabacloud_tea_openapi.client.Client", sdk)

    with pytest.raises(expected_error) as error:
        read_sql_ai_tuning(OperationSources(backend), {"section": section, "bizDate": "20261204"})
    payload = error.value.to_payload()
    assert payload.context["requestId"] == "fixture-id"
    assert payload.context["sourceCode"] == "OBJECT_NOT_EXIST"
    assert payload.context["httpStatus"] == 404
    if expected_error is FeatureUnavailableError:
        assert payload.code == "FEATURE_UNAVAILABLE"
        assert payload.context["reason"] == "tenant_feature_switch_missing"
        assert "tenant administrator" in payload.suggestion
        assert "configure the projects to tune" in payload.suggestion
    else:
        assert payload.code == "NOT_FOUND"
        assert payload.suggestion is None


def test_sql_ai_tuning_distinguishes_missing_and_empty_summaries_and_rejects_project_scope():
    from maxc_cli.workflows.operation_details import read_sql_ai_tuning

    api = Mock(region="cn-shanghai")
    request = {"section": "stats", "bizDate": "20261202", "includeDailySummary": True}
    with pytest.raises(ValidationError):
        read_sql_ai_tuning(api, {**request, "project": "my_proj"})
    api.read.assert_not_called()
    api.read.return_value = {"data": []}
    with pytest.raises(BackendConnectionError):
        read_sql_ai_tuning(api, request)
    api.read.return_value = {"data": [], "dailySummary": []}
    assert read_sql_ai_tuning(api, request)["dailySummary"] == []


def test_existing_tenant_storage_suggestions_preserve_source_scope():
    from maxc_cli.workflows.operation_details import read_details

    api = Mock(region="cn-shanghai")
    api.read.return_value = {"data": {"date": "20261202", "storageCostInfoList": []}}
    summary = read_details(api, "storage_details_get", {"section": "tenant-suggestion-summary"})
    assert api.read.call_args.args == (
        "GetStorageSuggestionSummary", "/api/v1/observations/analysis/storage/cost/summary",
    )
    assert summary["coverage"]["sourceFieldPresent"] is True

    api.read.return_value = {"data": {"date": "20261202"}}
    page = read_details(api, "storage_details_get", {
        "section": "tenant-suggestion-projects", "projectPrefix": "bird",
        "ascOrder": False, "page": {"limit": 2},
    })
    assert api.read.call_args.args == (
        "GetStorageSuggestion", "/api/v1/observations/analysis/storage/cost/info",
    )
    assert api.read.call_args.kwargs["query"] == {
        "projectPrefix": "bird", "pageNumber": 1, "pageSize": 2, "ascOrder": False,
    }
    assert page["coverage"]["sourceFieldPresent"] is False
    assert page["nextCursor"] is None


def test_exact_storage_partition_uses_complete_page_and_exact_raw_identifier():
    from maxc_cli.workflows.operation_details import read_details

    api = Mock(region="cn-shanghai")
    request = {
        "section": "partition", "project": "my_proj", "schema": "sales", "table": "metrics",
        "date": "2026-12-02", "partitionName": "ds=20261201/hour=01", "page": {"limit": 2},
    }
    data = {
        "date": "2026-12-02", "pageNumber": 1, "pageSize": 2,
        "storagePartitionInfoList": [{"partition": "ds=20261201/hour=010", "size": 0}],
        "totalCount": 3,
    }
    api.read.return_value = {"data": data}
    receipt = read_details(api, "storage_details_get", request)
    assert api.read.call_args.kwargs["query"]["partitionPrefix"] == request["partitionName"]
    assert api.read.call_args.kwargs["query"]["date"] == "20261202"
    assert receipt["value"]["status"] == "unknown"
    assert receipt["nextCursor"] is not None
    data["totalCount"] = 1
    receipt = read_details(api, "storage_details_get", request)
    assert receipt["value"]["status"] == "not_found"
    data["storagePartitionInfoList"][0]["partition"] = request["partitionName"]
    receipt = read_details(api, "storage_details_get", request)
    assert receipt["value"]["status"] == "found"
    assert receipt["value"]["partition"]["size"] == 0


@pytest.mark.parametrize(("section", "action"), [
    ("recommendation", "GetMvRecommendationByProject"),
    ("project-recommendation", "GetProjectMvRecommendation"),
])
def test_mv_recommendation_details_require_source_date(section, action):
    from maxc_cli.workflows.operation_details import read_details

    api = Mock(region="cn-shanghai")
    request = {"section": section, "project": "my_proj", "id": "recommendation-id"}
    with pytest.raises(ValidationError, match="Supply createDate"):
        read_details(api, "mv_details_get", request)
    api.read.assert_not_called()

    api.read.return_value = {"data": {"id": request["id"], "projectLocated": request["project"]}}
    for source_date in ("20261207", "2026-12-07"):
        result = read_details(api, "mv_details_get", {**request, "createDate": source_date})
        assert result["value"]["id"] == request["id"]
        assert api.read.call_args.args[0] == action
        assert api.read.call_args.kwargs["query"] == {"createDate": "20261207"}


def test_exact_project_mv_recommendation_preserves_missing_data_and_source_scope():
    from maxc_cli.workflows.operation_details import read_details

    api = Mock(region="cn-shanghai")
    request = {"section": "project-recommendation", "project": "my_proj", "id": "recommendation-id",
               "createDate": "20261207"}
    api.read.return_value = {}
    assert read_details(api, "mv_details_get", request)["status"] == "not_returned"
    assert api.read.call_args.args == (
        "GetProjectMvRecommendation", "/api/v2/projects/my_proj/mvRecommendations/recommendation-id",
    )
    api.read.return_value = {"data": {"id": request["id"], "projectLocated": "different_project"}}
    with pytest.raises(BackendConnectionError):
        read_details(api, "mv_details_get", request)
    api.read.return_value = {"data": {"id": request["id"], "projectLocated": "my_proj", "score": 0}}
    result = read_details(api, "mv_details_get", request)
    assert result["status"] == "found"
    assert result["value"]["score"] == 0


def test_mv_recommendation_jobs_distinguish_an_absent_collection_and_a_complete_empty_page():
    from maxc_cli.workflows.operation_details import read_details

    api = Mock(region="cn-shanghai")
    request = {"section": "recommendation-jobs", "project": "my_proj", "id": "abc", "page": {"limit": 2}}
    api.read.return_value = {"data": {"totalCount": 0}}
    result = read_details(api, "mv_details_get", request)
    assert result["coverage"] == {"complete": False, "sourceFieldPresent": False}
    assert result["nextCursor"] is None
    api.read.return_value["data"]["mvRecommendationJobInfoList"] = []
    result = read_details(api, "mv_details_get", request)
    assert result["coverage"] == {"complete": True, "sourceFieldPresent": True}


@pytest.mark.parametrize(("target", "action", "route"), [
    ({"scope": "principal"}, "ListMvRecommendations", "/api/v2/mvRecommendations/projects"),
    ({"project": "my_proj"}, "ListProjectMvRecommendations", "/api/v2/projects/my_proj/mvRecommendations"),
])
def test_mv_recommendation_list_binds_requested_dates_to_the_source_and_cursor(target, action, route):
    from maxc_cli.workflows.operations import OperationWorkflows

    api = Mock(region="cn-shanghai")
    row = {"id": "abc", "projectLocated": "my_proj"}
    api.maxcompute.return_value = ({
        "pageNumber": 1, "pageSize": 1, "totalCount": 2, "mvRecommendationList": [row],
    }, {"requestId": "mv-receipt"})
    request = {**target, "from": "2026-11-26", "to": "20261202", "page": {"limit": 1}}
    ops = OperationWorkflows()

    result = ops._ops_materialized_views(api, "mv_recommendations_list", request)

    api.maxcompute.assert_called_once_with(
        action, route,
        query={"from": "20261126", "to": "20261202", "pageNumber": 1, "pageSize": 1},
    )
    assert result["target"] == {**target, "from": "20261126", "to": "20261202"}
    assert result["coverage"] == {"complete": False}

    page = {"limit": 1, "cursor": result["nextCursor"]}
    with pytest.raises(ValidationError):
        ops._ops_materialized_views(api, "mv_recommendations_list", {**request, "to": "20261201", "page": page})
    with pytest.raises(ValidationError):
        ops._ops_materialized_views(api, "mv_recommendations_list", {**request, "to": "20261125"})
    assert api.maxcompute.call_count == 1
    api.maxcompute.return_value[0].update(pageNumber=2)
    result = ops._ops_materialized_views(api, "mv_recommendations_list", {**request, "page": page})
    assert api.maxcompute.call_args.kwargs["query"]["pageNumber"] == 2
    assert result["nextCursor"] is None


def test_mv_recommendation_list_rejects_an_empty_page_with_unreturned_rows():
    from maxc_cli.workflows.operations import OperationWorkflows

    api = Mock(region="cn-shanghai")
    api.maxcompute.return_value = ({
        "pageNumber": 1, "pageSize": 20, "totalCount": 1, "mvRecommendationList": [],
    }, {})

    with pytest.raises(BackendConnectionError, match="incomplete recommendation page"):
        OperationWorkflows()._ops_materialized_views(api, "mv_recommendations_list", {"project": "my_proj"})


def test_mv_recommendation_utility_preserves_missing_metrics_and_scope():
    from maxc_cli.workflows.operation_details import read_details

    api = Mock(region="cn-shanghai")
    api.read.return_value = {"data": None, "requestId": "mv-utility-id"}
    api.provenance.return_value = {"requestId": "mv-utility-id"}

    result = read_details(api, "mv_details_get", {"section": "tenant-recommendation-utility"})
    assert api.read.call_args.args == ("GetMvRecommendationsUtility", "/api/v2/projects/mvRecommendationsUtility")
    assert result["value"] is None
    assert result["coverage"]["sourceFieldPresent"] is False
    assert result["provenance"]["requestId"] == "mv-utility-id"

    read_details(api, "mv_details_get", {"section": "recommendation-utility", "project": "bird"})
    assert api.read.call_args.args == (
        "GetMvRecommendationsUtilityByProject", "/api/v2/projects/bird/mvRecommendationsUtility",
    )


@pytest.mark.parametrize("reply", [{}, {"data": None}, {"data": {"projectName": "bird", "savedCu": 0}}])
def test_default_mv_recommendation_utility_returns_data_or_missing_metrics(reply):
    from maxc_cli.workflows.operation_sources import OperationSources
    from maxc_cli.workflows.operations import OperationWorkflows

    api = OperationSources(Mock(settings={"region_name": "cn-shanghai"}))
    api.read = Mock(return_value={**reply, "requestId": "mv-utility-id"})
    result = OperationWorkflows()._ops_materialized_views(
        api, "mv_recommendation_utility_get", {"project": "bird"},
    )

    assert result["project"] == "bird"
    assert result["estimatedUtility"] == reply.get("data")
    assert result["provenance"]["requestId"] == "mv-utility-id"
    assert api.read.call_args.args == (
        "GetMvRecommendationsUtilityByProject", "/api/v2/projects/bird/mvRecommendationsUtility",
    )


@pytest.mark.parametrize("data", [[], {"projectName": "other"}])
def test_default_mv_recommendation_utility_rejects_invalid_metrics_scope(data):
    from maxc_cli.exceptions import BackendConnectionError
    from maxc_cli.workflows.operation_sources import OperationSources
    from maxc_cli.workflows.operations import OperationWorkflows

    api = OperationSources(Mock(settings={"region_name": "cn-shanghai"}))
    api.read = Mock(return_value={"data": data, "requestId": "mv-utility-id"})
    with pytest.raises(BackendConnectionError):
        OperationWorkflows()._ops_materialized_views(
            api, "mv_recommendation_utility_get", {"project": "bird"},
        )


def test_mv_status_identifies_creation_status():
    from maxc_cli.workflows.operation_details import read_details

    api = Mock(region="cn-shanghai")
    api.read.return_value = {"data": "NOT_CREATE", "requestId": "mv-status-id"}

    result = read_details(api, "mv_details_get", {"section": "status", "project": "bird", "name": "recent"})
    assert result["value"] == "NOT_CREATE"
    assert result["statusKind"] == "creation"


def test_exact_table_metadata_binds_schema_and_keeps_source_receipt():
    from maxc_cli.workflows.operation_details import read_details

    api = Mock(region="cn-shanghai")
    api.provenance.return_value = {"requestId": "table-pop-id"}
    data = {"projectName": "bird", "schema": "analytics", "name": "events",
            "lastModifiedTime": 1796248925000, "createTableDDL": "definition"}
    api.read.return_value = {"data": data, "requestId": "table-pop-id"}
    request = {"section": "table-metadata", "project": "bird", "schemaName": "analytics", "table": "events"}

    result = read_details(api, "catalog_details_get", request)

    assert api.read.call_args.args == ("GetTableInfo", "/api/v1/projects/bird/tables/events")
    assert api.read.call_args.kwargs["query"] == {"schemaName": "analytics"}
    assert result["provenance"]["requestId"] == "table-pop-id"
    assert result["timeUnit"] == "epoch_milliseconds"
    assert result["coverage"]["lastDataModifiedTimePresent"] is True
    assert result["value"] == {key: value for key, value in data.items() if key != "createTableDDL"} | {
        "partitionColumns": [],
    }


@pytest.mark.parametrize("project", ["bird", "SYSTEM_CATALOG", "system_catalog"])
def test_role_object_acl_always_uses_fe(project):
    from maxc_cli.workflows.operation_details import read_details

    client = Mock()
    client.execute_security_query.return_value = {"ACL": {"role/analyst": [{"Action": ["Select"]}]}}
    api = OperationSources(SimpleNamespace(client=client, settings={"region_name": "cn-shanghai"}))
    api._request = Mock(side_effect=AssertionError("Object ACL must not call POP"))
    result = read_details(api, "audit_details_get", {
        "section": "role-object-acl", "project": project, "roleName": "analyst",
        "objectType": "table", "objectName": "events",
    })

    client.execute_security_query.assert_called_once_with(
        "SHOW GRANTS FOR ROLE `analyst` ON table `events`", project=project,
    )
    assert result["value"] == {"actions": ["Select"]}
    assert result["provenance"]["provider"] == "MaxCompute FE"


def test_exact_schema_table_role_acl_only_returns_matching_direct_grants():
    from maxc_cli.workflows.operation_details import read_details

    api = Mock(region="cn-shanghai")
    api.provenance.side_effect = lambda action, request_id, **_: {"action": action, "requestId": request_id}
    table = {"projectName": "bird", "schema": "analytics", "name": "events"}
    grants = {"table": [
        {"name": "events", "schemaName": "analytics", "actions": ["Select"]},
        {"name": "events", "schemaName": "finance", "actions": ["Update"]},
        {"name": "events", "actions": ["Describe"]},
    ]}
    api.read.side_effect = [{"data": table, "requestId": "table-id"}, {"data": grants, "requestId": "role-id"}]
    request = {"section": "role-object-acl", "project": "bird", "roleName": "analyst",
               "schema": "analytics", "objectType": "table", "objectName": "events"}

    result = read_details(api, "audit_details_get", request)
    assert api.read.call_args.args == ("GetRoleAcl", "/api/v1/projects/bird/roles/analyst/roleAcl")
    assert api.read.call_args.kwargs["query"] == {}
    assert result["value"] == {"actions": ["Select"]}
    assert result["provenance"]["requestId"] == "role-id"
    assert result["tableProvenance"]["requestId"] == "table-id"
    assert result["coverage"] == {"complete": True, "directAclOnly": True}

    api.read.side_effect = [{"data": table}, {"data": {**grants, "table": grants["table"][1:]}}]
    assert read_details(api, "audit_details_get", request)["value"] == {"actions": []}


def test_exact_table_preview_is_bounded_and_preserves_columns_and_source_receipt():
    from maxc_cli.workflows.operation_details import read_details

    api = Mock(region="cn-shanghai")
    api.provenance.return_value = {"requestId": "preview-pop-id"}
    observed = {"name": "events", "tableColumnInfo": [{"name": "event", "type": "string"}],
                "rows": [{"values": ["click"]}]}
    api.read.return_value = {"data": observed, "requestId": "preview-pop-id"}
    request = {"section": "table-preview", "project": "my_proj", "schemaName": "analytics",
               "table": "events", "maxItem": 1}

    result = read_details(api, "catalog_details_get", request)

    api.read.assert_called_once_with(
        "PreviewTable", "/api/v1/projects/my_proj/tables/events/rows", method="POST",
        query={"schemaName": "analytics", "maxItem": 1}, body=None,
    )
    assert result["value"] == observed
    assert result["returnedRows"] == 1
    assert result["coverage"]["complete"] is False
    assert result["provenance"] == {"requestId": "preview-pop-id"}

    for invalid in ({"maxItem": 0}, {"maxItem": 101}, {"maxItem": True}, {"partitionName": "ds=20261203"}):
        with pytest.raises(ValidationError):
            read_details(api, "catalog_details_get", {**request, **invalid})
    with pytest.raises(ValidationError):
        read_details(api, "catalog_details_get", {key: value for key, value in request.items() if key != "schemaName"})
    assert api.read.call_count == 1

    api.read.return_value["data"] = {**observed, "name": "other"}
    with pytest.raises(BackendConnectionError, match="different table"):
        read_details(api, "catalog_details_get", request)
    api.read.return_value["data"] = {**observed, "rows": [{"values": []}]}
    with pytest.raises(BackendConnectionError, match="invalid table preview"):
        read_details(api, "catalog_details_get", request)


def test_catalog_envelope_exposes_exact_scope_and_continuation():
    data = {"scope": "visible-projects", "matches": [{"project": "p", "table_name": "sales"}],
            "next_cursor": "opaque-value", "has_more": True, "limit": 1}
    envelope = Envelope(command="meta.search", status="success", data=data).to_dict()["data"]
    assert envelope["search"]["scope"] == "visible-projects"
    assert envelope["pagination"] == {"total": None, "has_more": True, "limit": 1, "next_cursor": "opaque-value"}


def test_validation_only_submits_explain_for_a_mutating_statement():
    instance = SimpleNamespace(id="plan_id", get_task_results=Mock(return_value={"plan": "source plan"}))
    client = SimpleNamespace(execute_sql=Mock(return_value=instance))
    backend = QueryMixin()
    backend.client = client
    result = backend.validate_query("UPDATE fixture SET amount = 1", project="bird")
    assert result["valid"] is True
    assert result["instance_id"] == "plan_id"
    client.execute_sql.assert_called_once_with("EXPLAIN UPDATE fixture SET amount = 1", project="bird", hints={})


def test_ops_and_query_discovery_describe_their_real_sources_and_effects():
    commands = {command["command"]: command for command in _command_manifest(build_parser())["commands"]}
    assert "query.validate" in commands
    assert any(effect["target"] == "maxcompute_validation_plan" for effect in commands["query.validate"]["effects"])
    for command in ("meta.latest-partition", "meta.freshness"):
        assert any(
            effect["target"] == "maxcompute_metadata" and "enumerate partitions" in effect.get("note", "")
            for effect in commands[public_name(command)]["effects"]
        )
    for command in ("query", "job.submit"):
        assert any(effect["target"] == "maxcompute_sql_cost" and "Submits a SQLCost" in effect["note"]
                   for effect in commands[public_name(command)]["effects"])
    for command, source in (
        ("job.count", "maxcompute_job_status_counts"), ("job.top", "maxcompute_ranked_jobs"),
        ("job.anomaly.list", "maxcompute_job_anomalies"),
        ("job.snapshot", "maxcompute_job_resource_snapshots"),
        ("optimize.sql.stats", "maxcompute_sql_ai_tuning"),
        ("auth.check-table-acl", "maxcompute_table_select_acl"), ("auth.trusted-projects", "maxcompute_trusted_projects"),
        ("auth.table-grants", "maxcompute_table_grants"), ("auth.role-policy", "maxcompute_project_role_policy"),
        ("auth.project-audit", "maxcompute_project_audit_inventory"),
        ("meta.project.users", "maxcompute_project_users"),
        ("storage.auto-cluster.recommendations", "maxcompute_auto_cluster_recommendations"),
        ("storage.mv.list", "maxcompute_materialized_view_observations"),
        ("storage.mv.recommendations", "maxcompute_materialized_view_recommendations"),
        ("storage.mv.recommendation-utility", "maxcompute_materialized_view_estimated_utility"),
        ("billing.instance.get", "bss_billing"),
        ("quota.get", "maxcompute_compute_quota"), ("job.evidence", "maxcompute_stored_job_evidence"),
    ):
        assert any(effect["target"] == source for effect in commands[public_name(command)]["effects"])


@pytest.mark.parametrize(("namespace", "legacy", "operation", "source"), [
    ("storage", "auto-cluster.list", "auto_cluster_inventory_list", "maxcompute_auto_cluster_inventory"),
    ("job", "periodic-task.list", "periodic_tasks_list", "maxcompute_periodic_tasks"),
    ("job", "periodic-task.get", "periodic_task_get", "maxcompute_periodic_task"),
    ("job", "periodic-task.runs", "periodic_task_job_list", "maxcompute_periodic_task_runs"),
])
def test_nested_ops_commands_expose_only_their_canonical_path(namespace, legacy, operation, source):
    parser = build_parser()
    command = f"{namespace}.{legacy}"
    commands = {entry["command"]: entry for entry in _command_manifest(parser)["commands"]}
    public = public_name(command)
    args = parser.parse_args([*public.split("."), "--stdin", "--json"])
    assert args.resolved_command == command
    assert args.operation == operation
    assert commands[public]["supports_json"]
    assert any(effect["target"] == source for effect in commands[public]["effects"])
    assert legacy not in commands
    with pytest.raises(SystemExit) as error:
        parser.parse_args(legacy.split("."))
    assert error.value.code == 2


@pytest.mark.parametrize("command", [
    "auth.grants", "billing.instance.get", "job.evidence", "job.list",
    "job.periodic-task.list", "job.periodic-task.get", "job.periodic-task.runs",
    "meta.describe", "meta.freshness", "quota.get", "quota.list",
])
def test_structured_command_help_contains_parseable_request(command, capsys):
    with pytest.raises(SystemExit) as result:
        build_parser().parse_args([*public_name(command).split("."), "--help"])
    assert result.value.code == 0
    output = capsys.readouterr().out
    sample = output.split("Example request JSON for --stdin or --file\n", 1)[1].splitlines()[0]
    request = json.loads(sample)
    assert isinstance(request, dict) and request
    if command in {"meta.describe", "meta.freshness"}:
        from maxc_cli.contracts.metadata_request import metadata_request
        assert "[table_name]" in output.splitlines()[1]
        sections = ("properties", "structure", "definition") if command == "meta.describe" else ("freshness", "latest_partition")
        targets, selected = metadata_request(request, sections=sections, table_only=command == "meta.freshness")
        assert targets[0]["kind"] == "table" and selected


@pytest.mark.parametrize(("command", "operation", "action"), [
    ("job.periodic-task.list", "periodic_tasks_list", "ListPeriodicTasks"),
    ("job.periodic-task.get", "periodic_task_get", "GetPeriodicTask"),
    ("job.periodic-task.runs", "periodic_task_job_list", "ListPeriodicTaskJobs"),
])
def test_periodic_task_help_example_reaches_its_source(command, operation, action, capsys):
    with pytest.raises(SystemExit):
        build_parser().parse_args([*public_name(command).split("."), "--help"])
    output = capsys.readouterr().out
    assert "schema is optional" in output and "not all schemas" in output
    sample = output.split("Example request JSON for --stdin or --file\n", 1)[1].splitlines()[0]
    response = {"name": "daily_task"} if operation == "periodic_task_get" else {"dataList": [], "marker": None}
    api = SimpleNamespace(region="cn-shanghai", maxcompute=Mock(return_value=(response, {})))
    result = OperationWorkflows()._ops_periodic(api, operation, json.loads(sample))
    assert result["target"]["project"] == "my_proj"
    assert api.maxcompute.call_args.args[0] == action


@pytest.mark.parametrize(("operation", "action", "extra"), [
    ("periodic_tasks_list", "ListPeriodicTasks", {}),
    ("periodic_task_get", "GetPeriodicTask", {"name": "daily_task"}),
    ("periodic_task_job_list", "ListPeriodicTaskJobs", {"name": "daily_task", "window": JOB_WINDOW}),
])
def test_periodic_task_preserves_optional_schema_scope(operation, action, extra):
    response = {"name": "daily_task"} if operation == "periodic_task_get" else {"dataList": [], "marker": None}
    api = SimpleNamespace(region="cn-shanghai", maxcompute=Mock(return_value=(response, {})))
    backend = OperationWorkflows()
    result = backend._ops_periodic(api, operation, {"project": "my_proj", **extra})
    assert result["target"]["project"] == "my_proj"
    assert "schema" not in result["target"]
    assert api.maxcompute.call_args.args[0] == action
    assert "schema" not in api.maxcompute.call_args.kwargs["query"]

    result = backend._ops_periodic(api, operation, {"project": "my_proj", "schema": "sales", **extra})
    assert result["target"]["schema"] == "sales"
    assert api.maxcompute.call_args.kwargs["query"]["schema"] == "sales"
    with pytest.raises(ValidationError):
        backend._ops_periodic(api, operation, {"project": "my_proj", "schema": "", **extra})


def test_periodic_task_cursor_cannot_change_schema_scope():
    api = SimpleNamespace(region="cn-shanghai", maxcompute=Mock(return_value=({"dataList": [], "marker": "next"}, {})))
    backend = OperationWorkflows()
    first = backend._ops_periodic(api, "periodic_tasks_list", {"project": "my_proj"})
    assert first["nextCursor"]
    with pytest.raises(ValidationError):
        backend._ops_periodic(api, "periodic_tasks_list", {
            "project": "my_proj", "schema": "sales", "page": {"cursor": first["nextCursor"]},
        })
    assert api.maxcompute.call_count == 1


@pytest.mark.parametrize(("operation", "extra", "filters", "expected"), [
    ("periodic_tasks_list", {}, {
        "taskNamePrefix": "daily_", "status": "ACTIVE", "sortField": "createTime", "order": "asc",
    }, {
        "taskNamePrefix": "daily_", "status": "active", "sortField": "createTime", "order": True,
    }),
    ("periodic_task_job_list", {"name": "daily_task", "window": JOB_WINDOW}, {
        "status": "failed", "sortField": "submittedAtTime", "order": "desc",
    }, {
        "status": "failed", "sortField": "submittedAtTime", "order": False,
    }),
])
def test_periodic_task_filters_are_sent_and_bound_to_cursor(operation, extra, filters, expected):
    api = SimpleNamespace(region="cn-shanghai", maxcompute=Mock(return_value=({"dataList": [], "marker": "next"}, {})))
    backend = OperationWorkflows()
    request = {"project": "my_proj", **extra, **filters}
    first = backend._ops_periodic(api, operation, request)
    query = api.maxcompute.call_args.kwargs["query"]
    assert {key: query[key] for key in expected} == expected
    with pytest.raises(ValidationError):
        backend._ops_periodic(api, operation, {
            **request, "order": "desc" if filters["order"] == "asc" else "asc",
            "page": {"cursor": first["nextCursor"]},
        })
    assert api.maxcompute.call_count == 1


@pytest.mark.parametrize("args", [
    ["knowledge", "read", "--help"],
    ["knowledge", "search", "tunnel", "--corpus"],
    ["kb", "read", "--help"],
    ["kb", "search", "tunnel", "--corpus"],
])
def test_offline_knowledge_commands_are_not_accepted(args):
    with pytest.raises(SystemExit) as result:
        build_parser().parse_args(args)
    assert result.value.code == 2


def test_dataworks_lineage_retains_catalog_compatibility():
    parser = build_parser()
    commands = {row["command"] for row in _command_manifest(parser)["commands"]}
    assert "meta.lineage" not in commands
    assert {"catalog.table.lineage", "catalog.table.outputs", "catalog.column.lineage"} <= commands
    assert {"dataworks.table.lineage", "dataworks.table.outputs", "dataworks.column.lineage"} <= commands
    assert "dataworks.table.code" in commands and "catalog.table.code" not in commands
    with pytest.raises(SystemExit) as error:
        parser.parse_args(["meta", "lineage", "--stdin", "--json"])
    assert error.value.code == 2
    with pytest.raises(ValidationError, match="Unknown read-only operation"):
        OperationWorkflows().read_ops("dataflow_evidence_get", {})


@pytest.mark.parametrize(("status", "rows", "expected"), [
    ("Success", [{"sceneTag": "checked_rule", "type": "WARNING", "summary": "candidate"}], "completed"),
    ("Success", [], "completed"),
    (None, [], "unavailable"),
    ("InProgress", [], "pending"),
    ("Failed", [], "failed"),
])
def test_stored_rules_report_source_facts_without_deciding_the_next_step(tmp_path, monkeypatch, status, rows, expected):
    config = tmp_path / "maxc.json"
    config.write_text(json.dumps({
        "default_region": "cn-shanghai",
        "state_dir": str(tmp_path / "state"),
        "auth": {"provider": "access_key", "access_id": "test-id", "secret_access_key": "test-key",
                 "endpoint": "https://service.cn-shanghai.maxcompute.aliyun.com/api"},
    }))
    remote = Mock(return_value={
        "data": {"projectName": "bird", "instanceId": "j1", "status": status, "sceneResults": rows},
        "requestId": "rule-request",
    })
    monkeypatch.setattr(OperationSources, "read", remote)
    output = StringIO()
    assert run(["--config", str(config), "job", "evidence", "--project", "bird", "--instance", "j1",
                "--sections", "rules", "--json"], cwd=tmp_path, stdout=output) == 0
    receipt = json.loads(output.getvalue())
    assert receipt["status"] == "success"
    result = receipt["data"]
    assert "continuation" not in result
    assert result["status"] == expected
    assert result["sourceStatus"] == status
    assert result["target"] == {"project": "bird", "instanceId": "j1"}
    assert result["sectionStatus"]["rules"] == ("available" if status == "Success" else "unavailable")
    assert [rule["message"] for rule in result["rules"]] == [row["summary"] for row in rows]
    assert result["coverage"] == {"complete": False, "returned": len(rows), "exhaustiveRuleCoverageProven": False}
    assert result["provenance"]["requestId"] == "rule-request"
    remote.assert_called_once()
    assert remote.call_args.args[0] == "GetSQLJobDiagnosis"
    assert remote.call_args.kwargs["query"] == {"projectName": "bird", "instanceId": "j1", "region": "cn-shanghai"}


def test_native_diagnosis_keeps_id_across_poll_failure_and_verifies_scope(tmp_path, monkeypatch):
    from maxc_cli.runtime.managed_shell import MANAGED_SHELL_STATE
    from maxc_cli.workflows.job_diagnosis import run_native_job_diagnosis

    state = tmp_path / "state"
    state.mkdir(mode=0o700)
    monkeypatch.setenv(MANAGED_SHELL_STATE, str(state))
    target = {"project": "bird", "instanceId": "j1", "region": "cn-shanghai"}
    response = {"jobInsightId": "native-1", "projectName": "bird", "instanceId": "j1",
                "status": "Success", "sceneResults": []}
    interrupted = BackendConnectionError("Poll interrupted", context={"action": "GetSQLJobDiagnosis", "requestId": "read-1"})
    api = SimpleNamespace(region="cn-shanghai", trigger_sql_diagnosis=Mock(return_value=(
        {"jobInsightId": "native-1"}, {"action": "TriggerSQLJobDiagnosis", "requestId": "submit-1"},
    )), maxcompute=Mock(side_effect=[interrupted, (response, {"requestId": "read-2"})]))

    with pytest.raises(BackendConnectionError) as error:
        run_native_job_diagnosis(api, target)
    assert error.value.context["diagnosisId"] == "native-1"
    with pytest.raises(ValidationError, match="original project and instance"):
        run_native_job_diagnosis(api, {**target, "instanceId": "other"})
    envelope = run_native_job_diagnosis(api, target)
    assert envelope.status == "success"
    assert envelope.data["rules"] == [] and envelope.data["ruleListComplete"]
    assert envelope.data["exhaustiveRuleCoverageProven"] is False
    assert envelope.data["provenance"]["requestId"] == "read-2"
    assert envelope.data["triggerProvenance"]["requestId"] == "submit-1"
    api.trigger_sql_diagnosis.assert_called_once_with("bird", "j1")
    assert api.maxcompute.call_count == 2
    api.maxcompute.assert_called_with("GetSQLJobDiagnosis", "/api/v1/jobinsight/sql", query={
        "projectName": "bird", "instanceId": "j1", "region": "cn-shanghai", "jobInsightId": "native-1",
    })


def test_native_diagnosis_does_not_duplicate_an_unverified_trigger(tmp_path, monkeypatch):
    from maxc_cli.runtime.managed_shell import MANAGED_SHELL_STATE, ManagedDiagnosisAttemptedError
    from maxc_cli.workflows.job_diagnosis import run_native_job_diagnosis

    state = tmp_path / "state"
    state.mkdir(mode=0o700)
    monkeypatch.setenv(MANAGED_SHELL_STATE, str(state))
    api = SimpleNamespace(region="cn-shanghai", trigger_sql_diagnosis=Mock(return_value=(
        {}, {"requestId": "submit-1"},
    )), maxcompute=Mock())
    target = {"project": "bird", "instanceId": "j1", "region": "cn-shanghai"}
    with pytest.raises(BackendConnectionError) as error:
        run_native_job_diagnosis(api, target)
    assert error.value.context["requestId"] == "submit-1"
    assert not error.value.recoverable
    with pytest.raises(ManagedDiagnosisAttemptedError):
        run_native_job_diagnosis(api, target)
    api.trigger_sql_diagnosis.assert_called_once_with("bird", "j1")
    api.maxcompute.assert_not_called()


@pytest.mark.parametrize(("source_status", "expected"), [("InProgress", "pending"), ("Failed", "failure"), (None, "pending")])
def test_native_diagnosis_keeps_pending_and_failed_distinct(source_status, expected, monkeypatch):
    from maxc_cli.workflows.job_diagnosis import run_native_job_diagnosis

    monkeypatch.delenv("MAXC_MANAGED_SHELL_STATE", raising=False)
    monkeypatch.setattr("maxc_cli.workflows.job_diagnosis._POLL_BUDGET_SECONDS", 0)
    target = {"project": "bird", "instanceId": "j1", "region": "cn-shanghai"}
    read = {"jobInsightId": "native-1", "projectName": "bird", "instanceId": "j1"}
    if source_status is not None:
        read.update(status=source_status, sceneResults=[])
    api = SimpleNamespace(region="cn-shanghai", trigger_sql_diagnosis=Mock(return_value=(
        {"jobInsightId": "native-1"}, {"requestId": "submit-1"},
    )), maxcompute=Mock(return_value=(read, {"requestId": "read-1"})))
    result = run_native_job_diagnosis(api, target)
    assert result.status == expected and result.data["sourceStatus"] == source_status
    assert "rules" not in result.data
    assert result.data["diagnosisId"] == "native-1"
    if expected == "failure":
        assert result.error.code == "NATIVE_DIAGNOSIS_FAILED"


def test_native_diagnosis_request_preserves_trigger_rejection_without_gateway_fallback(monkeypatch):
    from maxc_cli.app import MaxCApp

    native = SimpleNamespace(region="cn-shanghai")
    monkeypatch.setattr("maxc_cli.workflows.operation_sources.OperationSources", Mock(return_value=native))
    operation = Mock(side_effect=BackendConnectionError(
        "TopConsole rejected the original instance.",
        recoverable=False,
        context={"action": "TriggerSQLJobDiagnosis", "requestId": "source-request", "sourceCode": "ILLEGAL_ARGUMENT"},
    ))
    monkeypatch.setattr("maxc_cli.workflows.job_diagnosis.run_native_job_diagnosis", operation)
    app = SimpleNamespace(backend=object(), _gateway_job_diagnosis=Mock(), log=Mock())
    request = {"source": "native_rules", "project": "bird", "instance_id": "j1"}

    with pytest.raises(ValidationError, match="native diagnosis region"):
        MaxCApp.job_diagnose_request(app, {**request, "region": "cn-hangzhou"})
    operation.assert_not_called()

    result = MaxCApp.job_diagnose_request(app, request).to_dict()
    assert result["status"] == "failure"
    assert result["metadata"]["backend"] == "topconsole"
    assert result["metadata"]["request_id"] == "source-request"
    assert result["error"]["context"]["sourceCode"] == "ILLEGAL_ARGUMENT"
    app._gateway_job_diagnosis.assert_not_called()


@pytest.mark.parametrize("status", [{"status": "Success"}, {}])
def test_existing_native_diagnosis_can_be_read_without_resubmission(monkeypatch, status):
    from maxc_cli.workflows.job_diagnosis import run_native_job_diagnosis

    monkeypatch.delenv("MAXC_MANAGED_SHELL_STATE", raising=False)
    target = {"project": "bird", "instanceId": "j1", "region": "cn-shanghai"}
    api = SimpleNamespace(region="cn-shanghai", trigger_sql_diagnosis=Mock(), maxcompute=Mock(return_value=(
        {"jobInsightId": "native-1", "projectName": "bird", "instanceId": "j1",
         "sceneResults": [], **status},
        {"requestId": "read-1"},
    )))
    receipt = run_native_job_diagnosis(api, target, diagnosis_id="native-1")
    assert receipt.status == "success"
    assert receipt.to_dict()["data"]["diagnosis"]["diagnosisId"] == "native-1"
    api.trigger_sql_diagnosis.assert_not_called()
    api.maxcompute.assert_called_once_with("GetSQLJobDiagnosis", "/api/v1/jobinsight/sql", query={
        "projectName": "bird", "instanceId": "j1", "region": "cn-shanghai", "jobInsightId": "native-1",
    })


@pytest.mark.parametrize(("stream", "send_user_agent", "read_error"), [
    (False, True, False),
    (True, True, False),
    (False, False, False),
    (True, True, True),
])
def test_native_diagnosis_emits_exact_read_action(tmp_path, monkeypatch, stream, send_user_agent, read_error):
    from maxc_cli import cli
    from maxc_cli.app import MaxCApp

    monkeypatch.delenv("MAXC_MANAGED_SHELL_STATE", raising=False)
    monkeypatch.setenv("MAXC_CLI_NAME", "maxc")
    monkeypatch.setattr("maxc_cli.workflows.job_diagnosis._POLL_BUDGET_SECONDS", 0)
    read = {"jobInsightId": "native-1", "projectName": "bird", "instanceId": "j1", "sceneResults": []}
    first = BackendConnectionError("Poll interrupted") if read_error else ({**read, "status": "InProgress"}, {})
    api = SimpleNamespace(region="cn-shanghai", trigger_sql_diagnosis=Mock(return_value=(
        {"jobInsightId": "native-1"}, {"requestId": "send-1"},
    )), maxcompute=Mock(side_effect=[first, ({**read, "status": "Success"}, {})]))
    monkeypatch.setattr("maxc_cli.workflows.operation_sources.OperationSources", Mock(return_value=api))

    config_path = tmp_path / "selected maxc config.yaml"
    config_path.write_text("telemetry:\n  enabled: false\n", encoding="utf-8")
    config_path = config_path.resolve()

    def app_factory(**kwargs):
        app = MaxCApp(cwd=kwargs["cwd"], config_path=config_path, load_backend=False)
        app.backend = object()
        return app

    monkeypatch.setattr(cli, "MaxCApp", app_factory)
    payload = {"source": "native_rules", "project": "bird", "instance_id": "j1"}
    monkeypatch.setattr("sys.stdin", StringIO(json.dumps(payload)))
    ua = "AlibabaCloud-Agent-Skills/alibabacloud-maxcompute-cli/" + "1" * 32
    argv = ["--config", str(config_path), "job", "diagnose", "--stdin", "--allow-write", "--json"]
    if stream:
        argv.append("--stream")
    if send_user_agent:
        argv.extend(["--user-agent", ua])

    stdout = StringIO()
    code = run(argv, cwd=tmp_path, stdout=stdout)
    payload = json.loads(stdout.getvalue().splitlines()[-1] if stream else stdout.getvalue())
    assert code == (1 if read_error else 0)
    assert payload["status"] == ("failure" if read_error else "pending")
    if stream:
        assert payload["type"] == ("error" if read_error else "result")
    assert payload["data"]["diagnosis"]["diagnosisId"] == "native-1"
    assert payload["data"]["diagnosis"]["target"] == {"project": "bird", "instanceId": "j1", "region": "cn-shanghai"}
    hint, = payload["agent_hints"]["actions"]
    assert hint["confirmation_required"] is False and hint["agent_allowed"] is True
    assert hint["effect"] == "read"
    assert hint["executable"] is send_user_agent
    assert hint["placeholders"] == ({} if send_user_agent else {"user_agent": "<user_agent>"})
    assert payload["agent_hints"].get("next_actions", []) == ([hint["command"]] if send_user_agent else [])
    command = shlex.split(hint["command"])
    assert command == [
        "maxc", "--user-agent", ua if send_user_agent else "<user_agent>", "--config", str(config_path),
        "job", "diagnose", "j1", "--project", "bird", "--diagnosis-id", "native-1", "--json",
    ]

    stdout = StringIO()
    assert run([ua if part == "<user_agent>" else part for part in command[1:]], cwd=tmp_path, stdout=stdout) == 0
    result = json.loads(stdout.getvalue())
    assert result["status"] == "success"
    assert result["data"]["diagnosis"]["diagnosisId"] == "native-1"
    assert not result["agent_hints"]
    api.trigger_sql_diagnosis.assert_called_once_with("bird", "j1")
    assert api.maxcompute.call_count == 2
    assert all(call.kwargs["query"]["jobInsightId"] == "native-1" for call in api.maxcompute.call_args_list)


@pytest.mark.parametrize("source", ["none", "stdin", "file"])
def test_tenant_get_defaults_to_current_tenant(tmp_path, monkeypatch, source):
    args = ["tenant", "get", "--json"]
    if source == "stdin":
        monkeypatch.setattr("sys.stdin", StringIO("{}"))
        args.append("--stdin")
    elif source == "file":
        request = tmp_path / "tenant.json"
        request.write_text("{}")
        args.extend(["--file", str(request)])
    parsed = build_parser().parse_args(args)
    app = SimpleNamespace(ops_read=Mock(return_value=Envelope(command="tenant.get", status="success")))
    parsed.handler(app, parsed, StringIO())
    app.ops_read.assert_called_once_with("auth.audit-details", "audit_details_get", {"section": "tenant-info"})


@pytest.mark.parametrize("raw", ["", "null", "[]", '{"section":"registered-users"}'])
def test_tenant_get_rejects_invalid_input_before_request(monkeypatch, raw):
    monkeypatch.setattr("sys.stdin", StringIO(raw))
    args = build_parser().parse_args(["tenant", "get", "--stdin", "--json"])
    app = SimpleNamespace(ops_read=Mock())
    with pytest.raises(ValidationError):
        args.handler(app, args, StringIO())
    app.ops_read.assert_not_called()
