"""Real-service CLI coverage with disposable, uniquely named test objects."""

import json
import os
import subprocess
import sys
from decimal import Decimal
from io import BytesIO
from time import monotonic, sleep
from uuid import uuid4
from xml.etree import ElementTree

import pytest

pytestmark = [pytest.mark.integration, pytest.mark.e2e]


@pytest.fixture(scope="module")
def test_project(tmp_path_factory):
    if os.environ.get("MAXC_NATIVE_OPS_E2E") != "1":
        pytest.skip("Set MAXC_NATIVE_OPS_E2E=1 for an approved disposable-resource test project.")
    from odps import ODPS
    from odps.accounts import AliyunAccount, StsAccount

    names = ("ALIBABA_CLOUD_ACCESS_KEY_ID", "ALIBABA_CLOUD_ACCESS_KEY_SECRET", "MAXCOMPUTE_PROJECT", "MAXCOMPUTE_ENDPOINT")
    if not all(os.environ.get(name) for name in names):
        pytest.fail("Missing the approved test connection environment.")
    key_id, secret, project, endpoint = (os.environ[name] for name in names)
    token = os.environ.get("ALIBABA_CLOUD_SECURITY_TOKEN")
    try:
        account = StsAccount(key_id, secret, token) if token else AliyunAccount(key_id, secret)
        client = ODPS(account=account, project=project, endpoint=endpoint)
        model = client.get_project(project)
        model.reload()
    except Exception as exc:
        pytest.fail(f"Cannot open the test connection ({type(exc).__name__}).", pytrace=False)
    directory = tmp_path_factory.mktemp("native-ops")
    config = directory / "config.yaml"
    config.write_text(f"default_region: {model.region_id}\n", encoding="utf-8")
    env = {**os.environ, "MAXC_CONFIG": str(config)}

    def run(*argv, body=None, write=False, expect="success"):
        flags = ["--allow-write"] if write else []
        if body is not None:
            flags.extend(("--request-json", json.dumps(body)) if write else ("--stdin",))
        result = subprocess.run([sys.executable, "-m", "maxc_cli", *argv, *flags, "--json"], cwd=directory,
                                env=env, input=json.dumps(body) if body is not None and not write else None,
                                text=True, capture_output=True, timeout=120, check=False)
        try:
            payload = json.loads(result.stdout)
        except json.JSONDecodeError:
            pytest.fail(f"{' '.join(argv)} returned invalid JSON.", pytrace=False)
        # Do not write raw service messages or request payloads to a shared test log.
        error = (payload.get("error") or {}).get("code")
        if payload.get("status") != expect or (result.returncode == 0) != (expect == "success"):
            pytest.fail(f"{' '.join(argv)} expected {expect}, got {payload.get('status')} ({error})", pytrace=False)
        return payload["data"] if expect == "success" else payload["error"]

    assert run("agent", "doctor", "--online")["ready"] is True
    return run, client, project


def test_project_reads(test_project):
    run, client, project = test_project
    quota = run("project", "default-quota", "get", body={"project": project})
    assert quota["value"]["defaultQuota"] == client.get_project(project).default_quota_nickname
    audit = run("permission", "audit", "project", body={"projects": [project], "dimensions": ["roles", "users", "tenantRoles", "trusted"]})
    assert audit["coverage"]["allDimensionsCompleted"] is True
    assert all(item["provenance"]["provider"] == "MaxCompute FE" for item in audit["projects"][0]["dimensions"].values())


@pytest.fixture
def objects(test_project):
    run, client, project = test_project
    prefix = "maxcnative_" + uuid4().hex[:10]
    cleanup = []

    def write(*argv, **fields):
        result = run(*argv, write=True, body={"project_name": project, **fields})
        assert result["source"]["provider"] == "MaxCompute FE"
        assert result["verification"] == "read_back_required"
        return result

    yield run, client, project, prefix, cleanup, write
    failures = []
    for name, remove, exists in reversed(cleanup):
        try:
            remove()
            deadline = monotonic() + 12
            while exists():
                if monotonic() >= deadline:
                    failures.append((name, "still exists"))
                    break
                sleep(0.5)
        except Exception as exc:
            failures.append((name, type(exc).__name__))
    assert not failures, f"E2E fixture cleanup failed for {failures}"


@pytest.fixture
def table_name(objects):
    _, client, project, prefix, cleanup, _ = objects
    table = prefix + "_tbl"
    client.create_table(table, "id bigint, note string", project=project, lifecycle=1)
    cleanup.append((table, lambda: client.delete_table(table, project=project, if_exists=True),
                    lambda: client.exist_table(table, project=project)))
    return table


def test_resource_pagination_and_detail(objects):
    run, client, project, prefix, cleanup, _ = objects
    resources = [prefix + suffix for suffix in ("_a.txt", "_b.txt")]
    for name in resources:
        client.create_resource(name, "file", file_obj=BytesIO(b"native ops e2e\n"), project=project)
        cleanup.append((name, lambda name=name: client.delete_resource(name, project=project),
                        lambda name=name: client.exist_resource(name, project=project)))
    base = {"project": project}
    first = run("catalog", "resource", "list", body={**base, "page": {"limit": 1}})
    assert first["provenance"]["provider"] == "MaxCompute FE"
    assert len(first["value"]["resources"]) <= 1
    if first["nextCursor"]:
        second = run("catalog", "resource", "list", body={**base, "page": {"limit": 1, "cursor": first["nextCursor"]}})
        assert second["nextCursor"] != first["nextCursor"]
        assert len(second["value"]["resources"]) <= 1
    resource = run("catalog", "resource", "get", body={"project": project, "resourceName": resources[0]})
    assert resource["value"]["size"] == 15
    assert resource["value"]["type"] == "FILE"


def test_table_metadata_preview_definition_and_acl(objects, table_name):
    run, client, project, _, _, _ = objects
    table = table_name
    client.execute_sql(f"INSERT INTO `{table}` SELECT 17, CAST(NULL AS STRING)", project=project).wait_for_success()
    target = {"project": project, "schemaName": "default", "table": table}
    meta = run("catalog", "table", "describe", "--view", "catalog", body=target)
    assert meta["value"]["name"] == table
    preview = run("data", "preview", body={**target, "maxItem": 1})
    assert preview["provenance"]["provider"] == "MaxCompute Tunnel"
    assert preview["value"]["rows"] == [{"values": ["17", "NULL"]}]
    acl = run("permission", "can-i", "--source", "control-plane", body={"project": project, "table": table})
    assert acl["isGranted"] is True
    assert acl["provenance"]["provider"] == "MaxCompute FE"
    definition = run("catalog", "table", "describe", body={"targets": [{"project": project, "name": table}], "sections": ["definition"]})
    assert table.upper() in json.dumps(definition).upper()
    assert "CREATE TABLE" in json.dumps(definition).upper()



def test_table_preview_preserves_cell_format(objects):
    run, client, project, prefix, cleanup, _ = objects
    name = prefix + "_cell_formats"
    client.create_table(name, "f FLOAT, d DOUBLE, amt DECIMAL(10,3), payload BINARY, items ARRAY<BIGINT>",
                        project=project, lifecycle=1, hints={"odps.sql.type.system.odps2": "true"})
    cleanup.append((name, lambda: client.delete_table(name, project=project, if_exists=True),
                    lambda: client.exist_table(name, project=project)))
    client.write_table(name, [[0.1, 12500000.0, Decimal("1.240"), b"a|\n =", [1, None]]], project=project)
    receipt = run("data", "preview", body={"project": project, "schemaName": "default",
                                           "table": name, "maxItem": 1})
    assert receipt["value"]["rows"] == [{"values": ["0.1", "1.25E7", "1.24", "a=7C=0A=20=3D", "[1, NULL]"]}]


def test_lifecycle(objects):
    run, client, project, prefix, cleanup, write = objects
    if client.get_project(project).get_property("odps.tiered.storage.enable", "false") != "true":
        pytest.skip("A test project with tiered storage enabled is needed for the lifecycle mutation.")
    name = prefix + "_partitioned"
    table = client.create_table(name, ("id bigint", "part string"), project=project, lifecycle=1)
    cleanup.append((name, lambda: client.delete_table(name, project=project, if_exists=True),
                    lambda: client.exist_table(name, project=project)))
    table.create_partition("part='fixture'")
    write("storage", "lifecycle", "update", table_name=name, tier_to_low_frequency={
        "days_after_last_modification_greater_than": 30,
    })
    table.reload_extend_info()
    config = table.reserved["LifecycleConfig"]
    assert str(json.loads(config)["TierToLowFrequency"]["DaysAfterLastModificationGreaterThan"]) == "30"
    partition = {"table_name": name, "partition_spec": "part=fixture", "storage_tier": "lowfrequency"}
    missing = {**partition, "table_name": prefix + "_missing"}
    error = run("storage", "tier", "set", body={"project_name": project, "items": [partition, missing]},
                write=True, expect="failure")
    context = error["context"]
    assert context["completedOperations"] == 1
    assert [item["tableName"] for item in context["failedItems"]] == [missing["table_name"]]
    assert context["verification"] == "read_back_required"
    part = table.get_partition("part='fixture'")
    part.reload_extend_info()
    assert part.storage_tier_info.storage_tier.value == "lowfrequency"


def test_storage_tier(objects, table_name):
    run, client, project, _, _, write = objects
    tiered = client.get_project(project).get_property("odps.tiered.storage.enable", "false") == "true"
    body = {"project_name": project, "items": [{"table_name": table_name, "storage_tier": "lowfrequency"}]}
    if not tiered and not os.environ.get("MAXC_E2E_REQUIRE_STORAGE_TIER"):
        error = run("storage", "tier", "set", body=body, write=True, expect="failure")
        failed_items = error["context"]["failedItems"]
        assert failed_items[0]["tableName"] == table_name
        assert failed_items[0]["errorCode"]
        assert error["context"]["verification"] == "read_back_required"
        pytest.skip("FE rejected tier changes and the test project does not have tiered storage enabled.")
    tier = write("storage", "tier", "set", items=body["items"])
    assert tier["result"] == []
    table = client.get_table(table_name, project=project)
    table.reload_extend_info()
    assert table.storage_tier_info.storage_tier.value == "lowfrequency"


def test_role_acl_policy_and_members(objects, table_name):
    run, client, project, prefix, cleanup, write = objects
    role, table = prefix + "_role", table_name
    write("permission", "role", "create", role_name=role, role_type="resource")
    cleanup.append((role, lambda: client.delete_role(role, project=project),
                    lambda: client.exist_role(role, project=project)))
    role_policy = {"Version": "1", "Statement": []}
    write("permission", "role", "update", role_name=role, policy=role_policy,
          grant_acl={"table": [{"name": table, "actions": ["Select"]}]})
    policy = run("permission", "role", "policy", body={"project": project, "role": role})
    assert json.loads(policy["policy"]) == role_policy
    acl = run("permission", "role", "acl", "get", "--view", "role", body={"project": project, "roleName": role})
    assert any(row["name"] == table and "Select" in row["actions"] for row in acl["value"]["table"])
    members = run("permission", "role", "members", "list", "--view", "audit", body={"project": project, "roleName": role})
    assert members["value"]["users"] == []
    object_acl = run("permission", "role", "acl", "get", "--view", "object", body={"project": project, "roleName": role,
                                                   "objectType": "table", "objectName": table})
    assert "Select" in object_acl["value"]["actions"]
    user = client.get_project(project).current_user.display_name
    write("permission", "role", "members", "update", role_name=role, add_user_names=[user])
    members = run("permission", "role", "members", "list", "--view", "audit", body={"project": project, "roleName": role})
    assert any(row["name"] == user for row in members["value"]["users"])
    write("permission", "role", "members", "update", role_name=role, remove_user_names=[user])
    members = run("permission", "role", "members", "list", "--view", "audit", body={"project": project, "roleName": role})
    assert members["value"]["users"] == []


def test_current_user_info_and_permissions(test_project):
    run, client, project = test_project
    current = client.get_project(project).current_user
    user = run("permission", "user", "get", body={"project": project, "userId": current.id})
    assert user["value"]["id"] == current.id
    assert user["value"]["name"] == current.display_name
    permissions = run("permission", "user", "permissions", body={"project": project, "userName": current.display_name})
    assert permissions["documentStatus"] == "available"
    assert isinstance(permissions["permissions"], dict)


def test_packages(objects, table_name):
    run, client, project, prefix, cleanup, write = objects
    package, table = prefix + "_pkg", table_name
    write("permission", "package", "create", package_name=package)
    cleanup.append((package, lambda: client.execute_security_query(f"DROP PACKAGE `{package}`", project=project, output_json=False),
                    lambda: any(item["PackageName"] == package for item in
                                client.execute_security_query("SHOW PACKAGES", project=project).get("CreatedPackages", []))))
    write("permission", "package", "update", package_name=package,
          add={"resource_list": {"table": [{"name": table, "actions": ["Select"]}]}})
    package_list = run("permission", "package", "list", body={"project": project})
    assert any(item["name"] == package for item in package_list["value"]["createdPackages"])
    package_info = run("permission", "package", "get", "--view", "catalog", body={"project": project, "packageName": package})
    assert any(row["name"] == table for row in package_info["value"]["resourceList"]["table"])
    write("permission", "package", "update", package_name=package, remove={"resource_list": {"table": [{"name": table}]}})
    package_info = run("permission", "package", "get", "--view", "catalog", body={"project": project, "packageName": package})
    assert not package_info["value"].get("resourceList", {}).get("table")



def test_install_package_in_second_project(objects):
    run, client, project, prefix, cleanup, write = objects
    target = os.environ.get("MAXC_E2E_PACKAGE_TARGET_PROJECT")
    if not target or target == project:
        pytest.skip("Set MAXC_E2E_PACKAGE_TARGET_PROJECT to a second approved test project.")
    client.get_project(target).reload()
    package = prefix + "_install"
    qualified = f"{project}.{package}"

    def exists(scope, section):
        document = client.execute_security_query("SHOW PACKAGES", project=scope)
        return any(row["PackageName"] == package for row in document.get(section, []))

    write("permission", "package", "create", package_name=package)
    cleanup.append((package, lambda: client.execute_security_query(f"DROP PACKAGE `{package}`", project=project,
                                                                   output_json=False),
                    lambda: exists(project, "CreatedPackages")))
    write("permission", "package", "update", package_name=package, add={"allowed_project_list": [{"project_name": target}]})
    details = run("permission", "package", "get", "--view", "catalog", body={"project": project, "packageName": package})
    assert any(item["project"].casefold() == target.casefold() for item in details["value"]["allowedProjectList"])

    def uninstall():
        if exists(target, "InstalledPackages"):
            client.execute_security_query(f"UNINSTALL PACKAGE `{project}`.`{package}`", project=target,
                                          output_json=False)

    cleanup.append((qualified, uninstall, lambda: exists(target, "InstalledPackages")))
    receipt = run("permission", "package", "create", write=True,
                  body={"project_name": target, "package_name": qualified, "is_install": True})
    assert receipt["source"]["provider"] == "MaxCompute FE"
    found = run("permission", "package", "list", body={"project": target})
    assert any(item["name"] == package and item["sourceProject"].casefold() == project.casefold()
               for item in found["value"]["installedPackages"])

    uninstall()
    assert not exists(target, "InstalledPackages")
    write("permission", "package", "update", package_name=package, remove={"allowed_project_list": [{"project_name": target}]})
    details = run("permission", "package", "get", "--view", "catalog", body={"project": project, "packageName": package})
    assert not any(item["project"].casefold() == target.casefold()
                   for item in details["value"].get("allowedProjectList", []))


def test_create_schema(objects):
    run, client, project, prefix, cleanup, write = objects
    name = prefix + "_schema"
    body = {"project_name": project, "schema_name": name, "comment": "MaxC native API E2E"}
    if client.get_project(project).get_property("odps.schema.model.enabled", "false") != "true":
        run("catalog", "schema", "create", write=True, body=body, expect="failure")
        pytest.skip("The test project uses the two-tier namespace.")
    write("catalog", "schema", "create", schema_name=name, comment=body["comment"])
    cleanup.append((name, lambda: client.delete_schema(name, project=project),
                    lambda: client.exist_schema(name, project=project)))
    found = run("catalog", "schema", "list", "--project", project)
    assert name in json.dumps(found)
    schema_url = f"{client.get_project(project).resource()}/schemas/{name}"
    document = ElementTree.fromstring(client.rest.get(schema_url).content)
    assert (document.findtext("Comment") or document.findtext("Description")) == body["comment"]
    duplicate = run("catalog", "schema", "create", write=True, body=body, expect="failure")
    assert duplicate["context"]["verification"] == "read_back_required"
    after_duplicate = ElementTree.fromstring(client.rest.get(schema_url).content)
    assert (after_duplicate.findtext("Comment") or after_duplicate.findtext("Description")) == body["comment"]

    resource_name = prefix + "_schema.txt"
    client.create_resource(resource_name, "file", file_obj=BytesIO(b"schema scope"), project=project, schema=name)
    cleanup.append((resource_name, lambda: client.delete_resource(resource_name, project=project, schema=name),
                    lambda: client.exist_resource(resource_name, project=project, schema=name)))
    page = run("catalog", "resource", "list", body={"project": project, "schema": name, "page": {"limit": 10}})
    assert [(item["name"], item["schema"], item["type"]) for item in page["value"]["resources"]] == [
        (resource_name, name, "FILE"),
    ]
    resource = run("catalog", "resource", "get", body={"project": project, "schemaName": name,
                                           "resourceName": resource_name})
    assert resource["value"]["size"] == 12

    table = prefix + "_partitions"
    client.create_table(table, ("id bigint", "ds string"), project=project, schema=name, lifecycle=1)
    cleanup.append((table, lambda: client.delete_table(table, project=project, schema=name, if_exists=True),
                    lambda: client.exist_table(table, project=project, schema=name)))
    hints = {"odps.namespace.schema": "true", "odps.sql.allow.namespace.schema": "true"}
    client.execute_sql(f"INSERT INTO `{project}`.`{name}`.`{table}` PARTITION (ds='fixture') SELECT 23",
                       project=project, hints=hints).wait_for_success()
    target = {"project": project, "schemaName": name, "table": table}
    meta = run("catalog", "table", "describe", "--view", "catalog", body=target)
    assert meta["value"]["partitionColumns"] == ["ds"]
    preview = run("data", "preview", body={**target, "maxItem": 1})
    assert preview["value"]["rows"] == [{"values": ["23", "fixture"]}]
    assert [column["name"] for column in preview["value"]["tableColumnInfo"]] == ["id", "ds"]
    ddl = run("catalog", "table", "describe", body={"targets": [{"project": project, "schema": name, "name": table}],
                                       "sections": ["definition"]})
    assert "PARTITIONED BY" in json.dumps(ddl).upper()


def test_project_description_write_and_restore(test_project):
    run, client, project = test_project
    if os.environ.get("MAXC_E2E_DESCRIPTION_PROJECT") != project:
        pytest.skip("Set MAXC_E2E_DESCRIPTION_PROJECT to the exact test project approved for description changes.")
    model = client.get_project(project)

    def description_from_fe():
        return ElementTree.fromstring(client.rest.get(model.resource()).content).findtext("Comment") or ""

    before = description_from_fe()
    description = "MaxC native API E2E " + uuid4().hex[:10] + " <&>"
    try:
        receipt = run("project", "description", "update", write=True,
                      body={"project_name": project, "comment": description})
        assert receipt["source"]["provider"] == "MaxCompute FE"
        assert run("project", "get", "--project", project)["description"] == description
    finally:
        if description_from_fe() == description:
            # Read FE XML afresh because PyODPS can retain a former comment when the XML element is empty.
            from maxc_cli.backends.fe.project import XML_HEADERS, project_xml

            client.rest.put(model.resource(), data=project_xml(project, description=before), headers=XML_HEADERS)
        assert description_from_fe() == before


def test_project_properties_resubmit_existing_value(test_project):
    run, client, project = test_project
    if os.environ.get("MAXC_E2E_DESCRIPTION_PROJECT") != project:
        pytest.skip("Set MAXC_E2E_DESCRIPTION_PROJECT to the exact project approved for test writes.")
    key = "odps.sql.timezone"
    properties = {key: run("project", "properties", "get", "--project", project, "--key", key).get("value")}
    if not properties.get(key):
        pytest.skip("The test project has no explicit SQL timezone to resubmit.")
    for request in ({"properties": {key: properties[key]}}, {"settings": {"timezone": properties[key]}}):
        receipt = run("project", "properties", "update", write=True, body={"project_name": project, **request})
        assert receipt["source"]["provider"] == "MaxCompute FE"
        assert run("project", "properties", "get", "--project", project, "--key", key)["value"] == properties[key]
