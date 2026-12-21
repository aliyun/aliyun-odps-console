from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from maxc_cli.backends import actiontrail
from maxc_cli.cli import build_parser
from maxc_cli.contracts.semantic import SemanticError, validate_lineage, writable_content
from maxc_cli.exceptions import ValidationError
from maxc_cli.workflows.operations import OperationWorkflows
from maxc_cli.workflows.quota_ha_restore import plan_quota_ha_restore
from maxc_cli.workflows.semantic_management import SemanticManager

GRAPH = {"granularity": "COLUMN", "nodes": [
    {"index": 0, "project": "audit", "table": "source", "column": "id"},
    {"index": 1, "project": "audit", "table": "destination", "column": "id"},
], "edges": [{"from": 0, "to": 1}]}


def test_public_semantic_commands_accept_lineage_options():
    parser = build_parser()
    read = parser.parse_args(["semantic", "package", "get", "sales", "--lineage", "--source", "PUBLISHED"])
    export = parser.parse_args(["semantic", "package", "export", "sales", "--include-lineage", "--output", "draft.json"])
    assert read.lineage and read.source == "PUBLISHED"
    assert export.include_lineage and export.source == "USER_DRAFT"


def test_lineage_paging_and_adjacency_are_bound_to_selected_revision():
    catalog = SimpleNamespace(semantic_request=Mock(return_value={
        "published": {"revisionId": "r1", "content": {"lineage": GRAPH}},
    }))
    manager = SemanticManager(catalog, "123")
    manager.read = lambda *args, **kwargs: {
        "identity": {"specId": "spec"}, "source": "PUBLISHED", "revisionId": "r1",
        "content": {"lineage": manager._lineage_graph("sales", "PUBLISHED", "r1")},
    }
    assert manager.get_lineage("sales", {"lineage_page_size": 2})["nextOffset"] == 2
    assert manager.get_lineage("sales", {"lineage_page_offset": 2, "expected_revision": "r1"})["edges"] == GRAPH["edges"]
    assert manager.get_lineage("sales", {"lineage_node": 1})["incoming"] == GRAPH["edges"]
    with pytest.raises(ValidationError, match="previous"):
        manager.get_lineage("sales", {"lineage_page_offset": 2})
    with pytest.raises(SemanticError, match="changed"):
        manager.get_lineage("sales", {"expected_revision": "r2"})
    catalog.semantic_request.assert_called_with("123", "GET", "sales", params={"includeLineage": "true"})


def test_lineage_clear_preserves_explicit_null_and_rejects_dangling_edges():
    assert writable_content({"lineage": None}) == {"lineage": None}
    with pytest.raises(ValidationError, match="valid indexes"):
        validate_lineage({**GRAPH, "edges": [{"from": 0, "to": 20}]})


def test_datascan_lineage_uses_catalog_request_shape_and_original_scan():
    catalog = Mock()
    catalog.semantic_request.return_value = {"specName": "sales", "specId": "spec"}
    manager = SemanticManager(catalog, "123")
    request = dict(selection="create-new", data_scan_name="scan", execution_project="p", generation_scopes="LINEAGE",
                   lineage_start_date="2026-11-01", lineage_end_date_exclusive="2026-12-01")
    assert manager.generate_suggestions("sales", **request)["status"] == "confirmation_required"
    catalog.semantic_data_scan_request.assert_not_called()
    def respond(_namespace, method, _scan, *, body):
        assert method == "POST"
        assert body["properties"]["lineage"] == {
            "upstreamDepth": 1, "downstreamDepth": 1, "startDate": "2026-11-01", "endDateExclusive": "2026-12-01",
        }
        return {**body, "namespaceId": "123", "jobId": "job"}
    catalog.semantic_data_scan_request.side_effect = respond
    assert manager.generate_suggestions("sales", **request, yes=True)["jobId"] == "job"
    with pytest.raises(ValidationError, match="precede"):
        manager.generate_suggestions("sales", **{**request, "lineage_start_date": "2026-12-01"}, yes=True)


def test_actiontrail_keeps_only_scoped_counts_and_rejects_unverified_pages(monkeypatch):
    end = datetime.now(timezone.utc).replace(microsecond=0)
    start = end - timedelta(hours=1)
    event = {"eventName": "GrantRole", "serviceName": "MaxCompute", "acsRegion": "cn-shanghai",
             "eventId": "one", "eventTime": start.isoformat(), "additionalEventData": {"ProjectName": "audit"},
             "responseElements": {"success": True}, "userIdentity": {"name": "private-principal"}}
    page = {"StartTime": start.isoformat(), "EndTime": end.isoformat(), "RequestId": "receipt",
            "Events": [event, event, {**event, "eventId": "other", "additionalEventData": {"ProjectName": "foreign"}}]}
    client = Mock()
    client.return_value.request.return_value = page
    monkeypatch.setattr(actiontrail, "SignedOpenAPI", client)
    result = actiontrail.read_project_events(object(), "cn-shanghai", "audit", (start, end))
    assert result["counts"] == {"GrantRole": {"succeeded": 1}}
    assert "private-principal" not in str(result)
    query = client.return_value.request.call_args.kwargs["query"]
    assert query["LookupAttribute.1.Value"] == "audit"
    page["StartTime"] = end.isoformat()
    with pytest.raises(actiontrail.BackendConnectionError) as error:
        actiontrail.read_project_events(object(), "cn-shanghai", "audit", (start, end))
    assert error.value.context is client.return_value.provenance.return_value
    client.return_value.provenance.assert_called_once_with("LookupEvents", "receipt", service="ActionTrail")


def test_project_actiontrail_skips_unverified_scope_before_calling_lookup(monkeypatch):
    end = datetime.now(timezone.utc).replace(microsecond=0)
    start = end - timedelta(hours=1)
    audit = OperationWorkflows()
    audit.client = SimpleNamespace(account=object())
    metadata = {
        "local": ("cn-hangzhou", start.isoformat()),
        "remote": ("cn-shenzhen", start.isoformat()),
        "no_region": (None, start.isoformat()),
        "new_project": ("cn-hangzhou", end.isoformat()),
        "no_creation": ("cn-hangzhou", None),
    }
    audit.describe_project = lambda project: {
        "name": project, "region": metadata[project][0], "creation_time": metadata[project][1],
    }
    lookup = Mock(return_value={"counts": {}, "requestIds": ["local-request"]})
    monkeypatch.setattr("maxc_cli.workflows.operations.read_project_events", lookup)
    result = audit._ops_project_audit(SimpleNamespace(region="cn-hangzhou"), "project_audit_read", {
        "projects": list(metadata), "dimensions": ["actionTrail"],
        "actionTrailWindow": {"start": start.isoformat(), "end": end.isoformat()},
    })
    replies = {item["project"]: item["dimensions"]["actionTrail"] for item in result["projects"]}
    lookup.assert_called_once_with(audit.client.account, "cn-hangzhou", "local", (start, end))
    assert replies["local"] == {"status": "completed", "counts": {}, "requestIds": ["local-request"]}
    assert replies["remote"] == {
        "status": "skipped", "code": "PROJECT_REGION_MISMATCH",
        "scope": {"project": "remote", "region": "cn-hangzhou", "projectRegion": "cn-shenzhen"},
    }
    assert replies["no_region"]["code"] == "PROJECT_REGION_UNKNOWN"
    assert replies["new_project"]["code"] == "PROJECT_AUDIT_WINDOW_OUTSIDE_LIFETIME"
    assert replies["no_creation"]["code"] == "PROJECT_CREATION_TIME_UNKNOWN"
    assert result["coverage"]["allDimensionsCompleted"] is False


def test_quota_internal_name_and_level_are_checked_before_regional_metrics():
    backend = OperationWorkflows()
    backend.client = SimpleNamespace(project=None, default_tenant=SimpleNamespace(tenant_id="tenant"),
                                     get_quota=Mock())
    backend.client.get_quota.return_value = SimpleNamespace(
        nickname="actual_child", name="dp_child", parent_nickname="actual_parent", parent_name="os_parent",
        parent_id="10", region_id="cn-shanghai", tenant_id="tenant", reload=Mock(),
    )
    api = SimpleNamespace(region="cn-shanghai", maxcompute=Mock())
    lookup = {"name": "dp_child", "level": "secondary"}
    assert backend._quota_fe(api, lookup).nickname == "actual_child"
    with pytest.raises(ValidationError, match="level"):
        backend._quota_detail(api, {**lookup, "level": "primary"})
    api.maxcompute.assert_not_called()


def test_ha_restore_returns_first_capacity_preserving_step_only():
    def quota(nick, quota_id, *, parent=None, amount=8, spec=None):
        return {"nickName": nick, "regionId": "cn-shanghai", "status": "ON", "type": "FUXI_OFFLINE",
                "tenantId": "tenant", "id": quota_id, "name": "internal_" + nick, "version": "v1",
                "createTime": int(quota_id), "parentId": parent,
                "parameter": {"minCU": amount, "maxCU": 8},
                "billingPolicy": {"odpsSpecCode": spec, "billingMethod": "subscription"}}
    root_src = quota("standard", "1", spec="OdpsPlusStandard")
    root_dst = quota("ha", "2", spec="OdpsPlusHa")
    def snapshot(root, children):
        plan = {"name": "Default", "quota": {**root, "subQuotaInfoList": children}}
        return {"QueryQuota": root, "GetEffectivePlan": plan, "ListQuotasPlans": {"planList": [plan]},
                "GetQuotaSchedule": []}
    src = snapshot(root_src, [quota("default_src", "3", parent="1", amount=5), quota("etl", "8", parent="1", amount=3)])
    dst = snapshot(root_dst, [quota("default_dst", "4", parent="2")])
    def read(action, route, **kwargs):
        return (src if "/standard/" in route else dst)[action], {"requestId": action}
    api = SimpleNamespace(region="cn-shanghai", maxcompute=Mock(side_effect=read))
    args = {"source": "standard", "target": "ha"}
    plan = plan_quota_ha_restore(api, args)
    step = plan["nextStep"]
    assert plan["childMapping"] == {"default_src": "default_dst", "etl": "etl_ha_8_2"}
    assert step["command"] == "quota.sub-quota.batch-update"
    assert step["request"]["quota_nickname"] == "ha"
    assert [item["quota"]["parameter"]["min_cu"] for item in step["request"]["actions"]] == [3, 5]
    root_dst["tenantId"] = "foreign"
    with pytest.raises(ValidationError, match="same tenant"):
        plan_quota_ha_restore(api, args)


@pytest.mark.parametrize("parent_id", ["0", 0])
def test_fe_root_quota_sentinel_does_not_become_a_regional_parent(parent_id):
    backend = OperationWorkflows()
    root = SimpleNamespace(
        nickname="pool", name="dp_pool", id="10", parent_nickname="NONE", parent_name=None,
        parent_id=parent_id, region_id="cn-shanghai", tenant_id="tenant", reload=Mock(),
        resource_system_type=SimpleNamespace(value="FUXI_OFFLINE"), status=None, cluster=None, cpu=2, min_cpu=None, adhoc_cpu=None,
    )
    backend.client = SimpleNamespace(project=None, default_tenant=SimpleNamespace(tenant_id="tenant"),
                                     get_quota=Mock(return_value=root))
    response = {"id": "10", "name": "dp_pool", "nickName": "pool", "type": "FUXI_OFFLINE",
                "tenantId": "tenant", "regionId": "cn-shanghai"}
    api = SimpleNamespace(region="cn-shanghai", provenance=Mock(), maxcompute=Mock(return_value=(response, {})))
    ref = {"name": "pool", "level": "primary"}
    assert backend._quota_detail(api, ref)[0] == response
    api.maxcompute.assert_called_once_with("QueryQuota", "/api/v1/quotas/pool/query")
    assert backend._ops_quota(api, "quota_config_get", {"quota": ref})["basic"]["parent"] == {
        "id": None, "name": None, "nickname": None,
    }
    root.parent_id = "42"
    assert backend._quota_nickname(root)["parent"] == {"name": "NONE"}
    with pytest.raises(ValidationError, match="level"):
        backend._quota_fe(api, ref)


@pytest.mark.parametrize("payload", [[], [{"type": "once", "plan": "night"}], {"schedules": []}])
def test_quota_schedule_response_is_normalized_only_for_schedules(payload):
    from maxc_cli.exceptions import BackendConnectionError
    from maxc_cli.workflows.operation_sources import OperationSources

    api = OperationSources(SimpleNamespace(settings={"region_name": "cn-shanghai"}))
    api.read = Mock(return_value={"data": payload, "requestId": "source-receipt"})
    actual, receipt = api.maxcompute("GetQuotaSchedule", "/schedule")
    assert actual == ({"schedules": payload} if isinstance(payload, list) else payload)
    assert receipt["requestId"] == "source-receipt"
    if isinstance(payload, list):
        with pytest.raises(BackendConnectionError):
            api.maxcompute("GetQuotaPlan", "/plan")
