"""Cross-schema storage ranking and exact project/user batch reads."""

import json
import subprocess
import sys
from unittest.mock import Mock, call

import pytest

from maxc_cli.exceptions import (
    FeatureUnavailableError,
    PermissionDeniedError,
    TwoTierNamespaceError,
    ValidationError,
)
from maxc_cli.workflows.operation_sources import OperationSources
from maxc_cli.workflows.operations import OperationWorkflows

pytestmark = pytest.mark.unit

TARGET = {"project": "demo", "userName": "RAM$example:alice"}
DATE = "20261217"


@pytest.fixture
def backend():
    backend = OperationWorkflows()
    backend.settings = {"region_name": "cn-hangzhou"}
    backend.client = Mock()
    backend.list_schemas = Mock(return_value=[{"name": "other"}, {"name": "default"}])
    return backend


def permissions(backend, **request):
    return backend._ops_user_permissions(OperationSources(backend), "project_user_permissions_get", request)


def test_batch_uses_existing_caller_grants_and_retrieves_full_details(backend):
    grants = [{"Action": ["Select"], "Resource": [f"t{i}"], "Effect": "Allow"} for i in range(4)]
    backend.client.execute_security_query.return_value = {
        "Roles": ["dev"], "SuperPrivileges": [], "Creator": [], "ACL": {"user": grants}, "Policy": {},
    }
    result = permissions(backend, principals=[TARGET] * 100)
    assert result["requestedCount"] == 100 and result["uniqueCount"] == 1 and result["duplicateCount"] == 99
    backend.client.execute_security_query.assert_called_once_with("SHOW GRANTS FOR `RAM$example:alice`", project="demo")
    assert result["collectionComplete"] and not result["complete"]
    assert result["detailPrincipals"] == [TARGET]
    item, = result["items"]
    assert item["target"] == TARGET and item["detailRequired"] and item["missingFields"] == []
    assert len(item["permissions"]["acl"]["user"]) == 3 and item["counts"]["acl"] == 4
    assert item["permissions"]["roles"] == ["dev"]
    full = permissions(backend, principals=result["detailPrincipals"], detailLevel="full")
    assert full["complete"] and not full["detailPrincipals"]
    assert full["items"][0]["permissions"] == permissions(backend, **TARGET)["permissions"]


def test_batch_preserves_unknowns_denials_and_distinct_projects(backend):
    def read(action, path, *, query):
        if query["projectName"] == "denied":
            raise PermissionDeniedError("permission denied")
        if query["projectName"] == "absent":
            return {}
        return {"userInfoPermission": {"roles": []}}

    pairs = [{**TARGET, "project": name} for name in ("demo", "denied", "absent")]
    api = OperationSources(backend)
    api.read = Mock(side_effect=read)
    result = backend._ops_user_permissions(api, "", {"principals": pairs + [TARGET]})
    assert [item["target"] for item in result["items"]] == pairs
    assert not result["collectionComplete"] and not result["complete"]
    ok, denied, absent = result["items"]
    assert ok["permissions"] == {"roles": []} and "acl" in ok["missingFields"]
    assert denied["status"] == "failed" and denied["code"] == PermissionDeniedError.error_code
    assert absent["documentStatus"] == "not_returned" and "permissions" not in absent
    assert absent["code"] == "MISSING_PERMISSION_DOCUMENT"
    assert result["errorCount"] == 2 and result["successCount"] == 1


@pytest.mark.parametrize("payload", [
    {"principals": []}, {"principals": [TARGET] * 101}, {"principals": [TARGET], **TARGET},
    {"principals": [TARGET, {"project": "demo", "userName": "BAD`;"}]},
    {"principals": [TARGET, {"project": "p/d", "userName": "user"}]},
    {"principals": [TARGET], "detailLevel": "everything"},
])
def test_batch_validates_every_pair_before_reading(backend, payload):
    with pytest.raises(ValidationError):
        permissions(backend, **payload)
    backend.client.execute_security_query.assert_not_called()


def storage(backend, api, *, cursor=None, date=DATE, limit=2):
    return backend._ops_storage(api, "storage_usage_query", {
        "scope": {"kind": "project", "name": "demo"}, "date": date, "page": {"limit": limit, "cursor": cursor},
    })


def storage_source(backend, inventory):
    api = OperationSources(backend)

    def read(action, path, *, query):
        assert action == "ListStorageTablesInfo"
        assert path == "/api/v1/observations/analysis/storage/projects/demo/tablesInfo"
        assert query["orderColumn"] == "totalStorage" and query["ascOrder"] is False
        schema, number, limit = query["schema"], query["pageNumber"], query["pageSize"]
        entries = inventory[schema]
        if isinstance(entries, Exception):
            raise entries
        rows = [{"schemaName": schema, "tableName": name, "projectName": "demo", "totalStorage": value,
                 "totalStorageUnit": unit, "storageType": "normal"} for name, value, unit in entries]
        return {"requestId": f"{schema}-{number}", "data": {
            "date": DATE, "pageNumber": number if rows else 0, "pageSize": limit, "totalCount": len(rows),
            "storageTableInfoList": rows[(number - 1) * limit:number * limit],
        }}

    api.read = Mock(side_effect=read)
    return api


def test_project_top_interleaves_visible_schemas_without_skipping_rows(backend):
    api = storage_source(backend, {
        "default": [("same", 901, "MB"), ("two", 800, "MB"), ("three", 0.75, "GB"), ("four", 1, "B")],
        "other": [("same", 1, "GB"), ("five", 2, "KB")],
    })
    first = storage(backend, api)
    assert first["coverage"]["complete"] and first["coverage"]["sourceTotal"] == 6
    assert first["objectsOrSeries"][0]["size"] == {"unit": "GB", "value": 1}
    second = storage(backend, api, cursor=first["nextCursor"])
    third = storage(backend, api, cursor=second["nextCursor"])
    assert third["nextCursor"] is None
    assert [(item["ref"]["schema"], item["ref"]["name"]) for response in (first, second, third)
            for item in response["objectsOrSeries"]] == [
        ("other", "same"), ("default", "same"), ("default", "two"),
        ("default", "three"), ("other", "five"), ("default", "four"),
    ]
    assert backend.list_schemas.call_args_list == [call(project="demo")] * 3
    for override in ({"date": "20261216"}, {"limit": 1}):
        with pytest.raises(ValidationError):
            storage(backend, api, cursor=first["nextCursor"], **override)
    backend.list_schemas.return_value = [{"name": "default"}]
    with pytest.raises(ValidationError):
        storage(backend, api, cursor=first["nextCursor"])


@pytest.mark.parametrize("issue", [PermissionDeniedError("denied"), [("bad", 2, "rows")], [("bad", -1, "B")]])
def test_project_top_partial_does_not_claim_global_rank(backend, issue):
    api = storage_source(backend, {"default": [("one", 1, "TB"), ("two", 1, "GB")], "other": issue})
    result = storage(backend, api, limit=1)
    assert not result["coverage"]["complete"] and result["nextCursor"] is None
    assert result["coverage"]["failedSchemas"][0]["schema"] == "other"
    assert result["objectsOrSeries"][0]["ref"]["name"] == "one"


def test_project_scope_only_falls_back_for_confirmed_two_tier(backend):
    api = storage_source(backend, {"default": []})
    backend.list_schemas.return_value = []
    with pytest.raises(FeatureUnavailableError):
        storage(backend, api)
    backend.list_schemas.side_effect = PermissionDeniedError("denied")
    with pytest.raises(PermissionDeniedError):
        storage(backend, api)
    api.read.assert_not_called()
    backend.list_schemas.side_effect = TwoTierNamespaceError("two tier")
    result = storage(backend, api)
    assert result["coverage"]["complete"] and result["coverage"]["sourceTotal"] == 0
    assert api.read.call_args.kwargs["query"]["schema"] == "default"


@pytest.mark.parametrize(("command", "hint"), [
    (["permission", "user", "permissions"], "principals"), (["storage", "usage"], "caller-visible"),
])
def test_read_batch_cli_help(command, hint):
    process = subprocess.run([sys.executable, "-m", "maxc_cli", *command, "--help"],
                             capture_output=True, check=True, text=True)
    assert hint in process.stdout


def test_batch_deadline_preserves_finished_results_and_stops_queued_reads(backend, monkeypatch):
    from threading import Event

    from maxc_cli.workflows import permission_batch

    release = Event()
    monkeypatch.setattr(permission_batch, "_DEADLINE_SECONDS", 0.2)
    monkeypatch.setattr(permission_batch, "_MAX_WORKERS", 1)
    api = OperationSources(backend)

    def read(action, path, *, query):
        if query["projectName"] == "blocked":
            release.wait(3)
        return {"userInfoPermission": {"roles": ["reader"]}}

    api.read = Mock(side_effect=read)
    try:
        result = backend._ops_user_permissions(api, "", {
            "principals": [{**TARGET, "project": name} for name in ("demo", "blocked", "queued")],
        })
        assert result["items"][0]["status"] == "completed"
        assert [item["code"] for item in result["items"][1:]] == ["TIMEOUT", "TIMEOUT"]
        assert api.read.call_count == 2
    finally:
        release.set()


@pytest.mark.parametrize(("command", "payload"), [
    (["permission", "user", "permissions"], {"principals": [TARGET]}),
    (["storage", "usage"], {"scope": {"kind": "project", "name": "demo"}, "date": DATE, "page": {"limit": 1}}),
])
def test_read_batch_cli_subprocess(tmp_path, command, payload):
    config = tmp_path / "config.json"
    config.write_text(json.dumps({
        "default_region": "cn-hangzhou", "state_dir": str(tmp_path / "state"),
        "auth": {"provider": "access_key", "access_id": "test-id", "secret_access_key": "test-key",
                 "endpoint": "https://service.cn-hangzhou.maxcompute.aliyun.com/api"},
    }))
    # Run the normal module entry point and replace only remote I/O.
    script = """
import runpy
from unittest.mock import patch
from maxc_cli.workflows.operation_sources import OperationSources
from maxc_cli.backends.fe.meta import MetaMixin

def read(self, action, path, *, query):
    if action == "ListUserPermissionsByProject":
        return {"userInfoPermission": {"roles": ["dev"]}}
    assert action == "ListStorageTablesInfo"
    schema = query["schema"]
    return {"data": {"date": query["date"], "pageNumber": 1, "pageSize": 1, "totalCount": 1,
        "storageTableInfoList": [{"projectName": "demo", "schemaName": schema, "tableName": "log",
        "totalStorage": 2 if schema == "other" else 1, "totalStorageUnit": "MB"}]}}
with patch.object(OperationSources, "read", read), patch.object(
    MetaMixin, "list_schemas", return_value=[{"name": "default"}, {"name": "other"}],
):
    runpy.run_module("maxc_cli", run_name="__main__")
"""
    process = subprocess.run([sys.executable, "-c", script, "--config", str(config), *command, "--stdin", "--json"],
                             input=json.dumps(payload), capture_output=True, text=True, timeout=20)
    assert process.returncode == 0, process.stdout + process.stderr
    result = json.loads(process.stdout)["data"]
    if command[0] == "storage":
        assert result["coverage"]["complete"] and result["objectsOrSeries"][0]["ref"]["schema"] == "other"
    else:
        assert result["items"][0]["target"] == TARGET and result["items"][0]["permissions"] == {"roles": ["dev"]}
        assert not result["complete"] and result["collectionComplete"]


def test_single_permission_detail_levels_keep_original_contract_and_target(backend):
    backend.client.execute_security_query.return_value = {"Roles": [f"role{i}" for i in range(22)]}
    original = permissions(backend, **TARGET)
    assert permissions(backend, **TARGET, detailLevel="full") == original
    assert set(original) == {"permissions", "target", "provenance", "documentStatus"}
    assert len(original["permissions"]["roles"]) == 22
    brief = permissions(backend, **TARGET, detailLevel="summary")
    assert brief["target"] == TARGET and brief["counts"] == {"roles": 22}
    assert len(brief["permissions"]["roles"]) == 20 and brief["detailRequired"]
    assert backend.client.execute_security_query.call_args_list == [
        call("SHOW GRANTS FOR `RAM$example:alice`", project="demo"),
    ] * 3
    assert brief == permissions(backend, principals=[TARGET])["items"][0]


@pytest.mark.parametrize("payload", [
    {**TARGET, "detailLevel": None}, {**TARGET, "detailLevel": "detailed"},
    {**TARGET, "detailLevel": "full", "principals": [TARGET]},
    {**TARGET, "detailLevel": "summary", "principals": [TARGET]},
    {"principals": [{**TARGET, "detailLevel": "full"}]},
])
def test_single_permission_rejects_unknown_or_mixed_detail_requests(backend, payload):
    with pytest.raises(ValidationError):
        permissions(backend, **payload)
    backend.client.execute_security_query.assert_not_called()
