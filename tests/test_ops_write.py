import json
from io import StringIO
from types import SimpleNamespace
from unittest.mock import Mock
from xml.etree import ElementTree

import pytest

from maxc_cli.cli import run
from maxc_cli.commands.layout import public_name
from maxc_cli.contracts.resource_writes import OPS_WRITES, ops_write_schemas
from maxc_cli.exceptions import MaxCError, ValidationError
from maxc_cli.workflows.operation_writes import run_ops_write

pytestmark = pytest.mark.unit


@pytest.mark.parametrize("command", OPS_WRITES)
def test_ops_write_stops_before_auth_without_opt_in(command):
    stdout, stderr = StringIO(), StringIO()
    result = run([*public_name(command).split("."), "--request-json", "{}", "--json"], stdout=stdout, stderr=stderr)
    assert result == 2
    assert json.loads(stdout.getvalue())["error"]["code"] == "WRITE_OPT_IN_REQUIRED"


def test_manifest_exposes_the_typed_request_and_write_effect():
    stdout = StringIO()
    assert run(["agent", "manifest", "--command", "project.create", "--json"], stdout=stdout) == 0
    entry = json.loads(stdout.getvalue())["data"]["commands"][0]
    assert entry["request_schema"] == ops_write_schemas()["project_create"]
    assert entry["effects"][0]["required_flag"] == "--allow-write"


def test_only_supported_quota_schedule_and_effective_plan_commands_are_exposed():
    stdout = StringIO()
    assert run(["agent", "manifest", "--json"], stdout=stdout) == 0
    ids = {entry["command"] for entry in json.loads(stdout.getvalue())["data"]["commands"]}
    assert {"quota.schedule.get", "quota.schedule.update", "quota.plan.effective"} <= ids
    assert ids.isdisjoint({"quota.schedule.create", "quota.plan.set-effective", "quota.effective-plan.get"})


def test_only_supported_environment_and_resilience_commands_are_exposed():
    stdout = StringIO()
    assert run(["agent", "manifest", "--json"], stdout=stdout) == 0
    ids = {entry["command"] for entry in json.loads(stdout.getvalue())["data"]["commands"]}
    assert {
        "permission.role.acl.get", "network.endpoint.list", "recovery.cross-region.get", "tenant.binding.list",
        "recovery.cross-region.create", "recovery.cross-region.delete",
        "recovery.same-city.create", "recovery.same-city.delete", "storage.tier.set",
    } <= ids
    assert ids.isdisjoint({
        "job.image.add", "job.image.delete", "recovery.cross-region.switch",
        "recovery.same-city.switch-quota-cluster", "tenant.update-settings", "tenant.update-bindings",
    })
    assert "storage.lifecycle.update" in ids


@pytest.fixture
def pop(monkeypatch):
    requests = []

    class FakeApi:
        def __init__(self, backend):
            self.region = backend.region

        def _request(self, action, path, **kwargs):
            requests.append((action, path, kwargs))
            return {"requestId": "write-receipt", "data": "success"}

        def read(self, action, path, *, query):
            requests.append((action, path, {"query": query}))
            return {"data": {"taskId": "ops-task", "agentType": "MaxAgent-Ops"}}

        def provenance(self, action, request_id, *, service):
            return {"action": action, "requestId": request_id, "provider": service}

    monkeypatch.setattr("maxc_cli.workflows.operation_writes.OperationSources", FakeApi)
    return requests


def test_quota_schedule_update_submits_complete_rules_to_the_same_put_route(pop):
    backend = SimpleNamespace(region="ap-northeast-1")
    rules = [
        {"id": "existing", "type": "daily", "plan": "default", "timezone": "UTC+9", "condition": {"at": "00:00"}},
        {"type": "daily", "plan": "day", "timezone": "UTC+9", "condition": {"at": "08:30"}},
    ]

    receipt = run_ops_write(backend, "quota.schedule.update", {"quota_nickname": "parent", "schedules": rules})

    [(action, path, options)] = pop
    assert (action, path, options["method"]) == ("UpdateQuotaSchedule", "/api/v1/quotas/parent/schedule", "PUT")
    assert json.loads(options["body"]) == [rules[0], {**rules[1], "id": "daily_08_30"}]
    assert receipt["verification"] == "read_back_required"


def test_sub_quota_create_and_delete_read_exact_source_configuration(pop, monkeypatch):
    billing = {"billingMethod": "subscription", "odpsSpecCode": "OdpsPlusStandard"}
    child = {"nickName": "old", "id": "12", "creatorId": "100", "type": "FUXI_OFFLINE",
             "parameter": {"minCU": 0, "maxCU": 1}}
    root = {"nickName": "parent", "regionId": "cn-shanghai", "id": "11", "creatorId": "100",
            "cluster": "compute", "billingPolicy": billing, "subQuotaInfoList": [child]}
    from maxc_cli.workflows import operation_writes

    read_quota = Mock(return_value=(root, {"requestId": "read-receipt"}))
    monkeypatch.setattr(operation_writes.OperationSources, "maxcompute", read_quota, raising=False)
    receipt = run_ops_write(SimpleNamespace(region="cn-shanghai"), "quota.sub-quota.batch-update", {
        "quota_nickname": "parent", "actions": [
            {"action": "create", "quota": {"nick_name": "new", "type": "FUXI_OFFLINE",
                                           "parameter": {"min_cu": 0, "max_cu": 1}}},
            {"action": "delete", "quota": {"nick_name": "old"}},
        ],
    })
    read_quota.assert_called_once_with("GetQuota", "/api/v1/quotas/parent")
    [(action, path, options)] = pop
    assert (action, path) == ("UpdateSubQuotas", "/api/v1/quotas/parent/subquotas")
    assert json.loads(options["body"]) == [
        {"action": "create", "quota": {"nickName": "new", "type": "FUXI_OFFLINE",
                                     "cluster": "compute", "parentId": "11", "creatorId": "100",
                                     "billingPolicy": billing, "parameter": {"minCU": 0, "maxCU": 1, "adhocCU": 0}}},
        {"action": "delete", "quota": child},
    ]
    assert receipt["verification"] == "read_back_required"


@pytest.fixture
def fe_backend():
    rest = Mock()
    rest.with_retry_enabled.return_value = rest
    rest.put.return_value.headers = {"x-odps-request-id": "write-receipt"}
    project = Mock()
    project.resource.return_value = "https://fe.example/projects/test_project"
    client = Mock(rest=rest)
    client.get_project.return_value = project
    return SimpleNamespace(settings={}, client=client)


def test_description_uses_exact_fe_project_without_pop_region(fe_backend):
    receipt = run_ops_write(fe_backend, "meta.project.update-description",
                            {"project_name": "test_project", "comment": "updated <&>"})
    location, = fe_backend.client.rest.put.call_args.args
    document = ElementTree.fromstring(fe_backend.client.rest.put.call_args.kwargs["data"])
    assert location == "https://fe.example/projects/test_project"
    assert document.findtext("Name") == "test_project"
    assert document.findtext("Comment") == "updated <&>"
    assert receipt["source"]["provider"] == "MaxCompute FE"
    assert receipt["source"]["requestId"] == "write-receipt"
    assert receipt["verification"] == "read_back_required"
    fe_backend.client.rest.with_retry_enabled.assert_called_once_with(False)


@pytest.mark.parametrize(("schema_model", "schema", "reference", "hints"), [
    ("false", None, "`test_project`.`fixture`", {}),
    ("true", None, "`test_project`.`default`.`fixture`", {"odps.default.schema": "default"}),
    ("true", "other", "`test_project`.`other`.`fixture`", {"odps.default.schema": "other"}),
])
def test_storage_tier_resolves_schema_for_the_target_project(fe_backend, schema_model, schema, reference, hints):
    project = fe_backend.client.get_project.return_value
    project.get_property.return_value = schema_model
    items = [{"table_name": "fixture", "storage_tier": "lowfrequency"}]
    if schema is not None:
        items[0]["schema_name"] = schema
    receipt = run_ops_write(fe_backend, "meta.table.set-storage-tier",
                            {"project_name": "test_project", "items": items})
    assert receipt["result"] == []
    args, kwargs = fe_backend.client.run_sql.call_args
    assert args == (f"ALTER TABLE {reference} SET TBLPROPERTIES ('storagetier'='lowfrequency')",)
    assert kwargs["project"] == "test_project"
    assert {key: kwargs["hints"].get(key) for key in hints} == hints
    if schema_model == "false":
        assert kwargs["hints"] == {}


def test_storage_tier_item_failure_fails_the_receipt_and_preserves_batch_context(fe_backend):
    fe_backend.client.get_project.return_value.get_property.return_value = "false"
    succeeded, failed = Mock(), Mock()
    failed.wait_for_success.side_effect = RuntimeError("storage tier rejected")
    fe_backend.client.run_sql.side_effect = [succeeded, failed]
    items = [
        {"table_name": "first", "storage_tier": "lowfrequency"},
        {"table_name": "second", "storage_tier": "longterm"},
    ]

    with pytest.raises(MaxCError) as captured:
        run_ops_write(fe_backend, "meta.table.set-storage-tier",
                      {"project_name": "test_project", "items": items})

    assert captured.value.context["completedOperations"] == 1
    assert captured.value.context["failedItems"][0]["tableName"] == "second"
    assert captured.value.context["verification"] == "read_back_required"
    assert fe_backend.client.run_sql.call_count == 2


@pytest.mark.parametrize("payload, key, value", [
    ({"properties": {"odps.sql.validate.orderby.limit": "false"}}, "odps.sql.validate.orderby.limit", "false"),
    ({"settings": {"retention_days": 7}}, "odps.timemachine.retention.days", "7"),
])
def test_property_writes_keep_wire_values(fe_backend, payload, key, value):
    run_ops_write(fe_backend, "meta.project.update-properties", {"project_name": "test_project", **payload})
    document = ElementTree.fromstring(fe_backend.client.rest.put.call_args.kwargs["data"])
    assert document.findtext("Properties/Property/Name") == key
    assert document.findtext("Properties/Property/Value") == value


def test_description_cannot_bundle_other_project_changes(pop):
    with pytest.raises(ValidationError):
        run_ops_write(
            SimpleNamespace(region="cn-shanghai"),
            "meta.project.update-description",
            {"project_name": "test_project", "comment": "description", "status": "frozen"},
        )
    assert not pop


def test_rejects_quota_plan_for_different_parent_before_dispatch(pop):
    with pytest.raises(ValidationError, match="parent Quota"):
        run_ops_write(
            SimpleNamespace(region="cn-shanghai"),
            "quota.plan.update",
            {"quota_nickname": "parent", "plan_name": "test_plan",
             "plan": {"name": "test_plan", "quota": {"nick_name": "other"}}},
        )
    assert not pop


def test_schedule_checks_exact_owner_via_existing_pop_before_write(pop):
    backend = SimpleNamespace(region="cn-shanghai")
    with pytest.raises(ValidationError, match="Select a MaxAgent schedule managed by this command"):
        run_ops_write(backend, "schedule.update", {"task_id": "other-task", "status": "disable"})
    assert [action for action, _, _ in pop] == ["GetTimeTask"]
    run_ops_write(backend, "schedule.update", {"task_id": "ops-task", "status": "disable"})
    assert [action for action, _, _ in pop[-2:]] == ["GetTimeTask", "UpdateTimeTask"]
    assert json.loads(pop[-1][2]["body"]) == {"taskId": "ops-task", "status": "disable"}


def test_tunnel_quota_setting_keeps_one_pop_write(pop, fe_backend):
    fe_backend.region = "cn-hangzhou"
    result = run_ops_write(fe_backend, "meta.project.update-properties", {
        "project_name": "test_project", "settings": {"tunnel_quota": "tunnel_quota", "retention_days": 7},
    })
    assert [action for action, _, _ in pop] == ["UpdateProjectBasicMeta"]
    assert pop[0][2]["body"]["properties"] == {"tunnelQuota": "tunnel_quota", "retentionDays": 7}
    assert result["source"]["provider"] == "MaxCompute"
    fe_backend.client.rest.put.assert_not_called()


def test_security_xml_preserves_unrequested_flags(fe_backend):
    rest = fe_backend.client.rest
    rest.get.return_value.content = (b"<SecurityConfiguration><LabelSecurity>true</LabelSecurity>"
                                     b"<CheckPermissionUsingAcl>true</CheckPermissionUsingAcl></SecurityConfiguration>")
    receipt = run_ops_write(fe_backend, "meta.project.update-security", {
        "project_name": "test_project", "using_acl": False,
    })
    assert receipt["source"]["provider"] == "MaxCompute FE"
    document = ElementTree.fromstring(rest.put.call_args.kwargs["data"])
    assert document.findtext("LabelSecurity") == "true"
    assert document.findtext("CheckPermissionUsingAcl") == "false"
    assert rest.put.call_args.kwargs["params"] == {"security_configuration": ""}


def test_enabling_ram_access_control_cannot_turn_it_off(fe_backend):
    with pytest.raises(ValidationError, match="Enabling RAM resource access control"):
        run_ops_write(fe_backend, "meta.project.update-security", {
            "project_name": "test_project", "enable_ram_resource_access_control": True,
        })
    fe_backend.client.rest.put.assert_not_called()


@pytest.mark.parametrize("current, extra_key", [
    ({}, True),
    ({"odps.security.ip.whitelist": "198.51.100.42"}, False),
])
def test_allowlist_initialization_preserves_an_existing_other_scope(fe_backend, current, extra_key):
    fe_backend.client.get_project.return_value.properties = current
    run_ops_write(fe_backend, "meta.project.set-ip-whitelist", {
        "project_name": "test_project", "vpc_ip_list": ["10.0.0.1"],
    })
    document = ElementTree.fromstring(fe_backend.client.rest.put.call_args.kwargs["data"])
    properties = {node.findtext("Name"): node.findtext("Value") for node in document.findall("Properties/Property")}
    expected = {"odps.security.vpc.whitelist": "10.0.0.1"}
    if extra_key:
        expected["odps.security.ip.whitelist"] = "\\N"
    assert properties == expected
