import io
import json
from types import SimpleNamespace
from unittest.mock import Mock
from xml.etree import ElementTree

import pytest

from maxc_cli import cli
from maxc_cli.backends.fe.project import project_operation
from maxc_cli.backends.fe.security import execute_security_operation
from maxc_cli.bootstrap import OdpsBackend
from maxc_cli.exceptions import FeatureUnavailableError, ValidationError
from maxc_cli.models import Envelope

pytestmark = pytest.mark.unit


@pytest.mark.parametrize("command", [
    ["query", "run", "DROP TABLE demo", "--force"],
    ["query","submit", "DROP TABLE demo", "--force"],
    ["job", "cancel", "test-job"],
    ["job", "diagnose", "--stdin"],
    ["job", "diagnose", "--file", "request.json"],
    ["schedule", "maxagent", "trigger", "--request-json", '{"task_id":"one","confirm_task_id":"one"}'],
    ["data", "upload", "demo", "--file", "data.csv"],
    ["semantic", "annotation", "clear", "demo"],
    ["semantic", "package", "delete", "demo", "--expected-spec-id", "id", "--yes"],
    ["permission", "role", "create", "demo", "--project", "example"],
    ["catalog", "schema", "create", "demo", "--project", "example"],
    ["permission", "package", "create", "demo", "--project", "example"],
    ["project", "description", "update", "--project", "example", "--description", "new comment"],
    ["project", "properties", "update", "--project", "example", "--key", "odps.sql.validate.orderby.limit", "--value", "true"],
    ["project", "enable-schema", "--project", "example", "--confirm-project", "example"],
    ["permission", "package", "add-object", "demo", "--project", "example", "--object-type", "table", "--object-name", "events", "--privilege", "select"],
    ["permission", "package", "remove-object", "demo", "--project", "example", "--object-type", "table", "--object-name", "events"],
    ["permission", "role", "acl", "grant", "demo", "--project", "example", "--object-name", "events", "--privilege", "select"],
    ["permission", "role", "acl", "revoke", "demo", "--project", "example", "--object-name", "events", "--privilege", "select"],
    ["permission", "role", "members", "add", "demo", "--project", "example", "--principal", "ALIYUN$1001"],
    ["permission", "role", "members", "remove", "demo", "--project", "example", "--principal", "ALIYUN$1001"],
])
def test_write_flag_is_required_before_entering_the_backend(monkeypatch, command):
    def unexpected_app(**kwargs):
        pytest.fail("write was allowed to enter app setup")

    monkeypatch.setattr(cli, "MaxCApp", unexpected_app)
    stdout = io.StringIO()
    assert cli.run([*command, "--json"], stdout=stdout) == 2
    assert json.loads(stdout.getvalue())["error"]["code"] == "WRITE_OPT_IN_REQUIRED"


@pytest.mark.parametrize("arguments, command, requires_write", [
    (["query", "run", "SELECT 1"], "query", False),
    (["job", "diagnose", "test-job"], "job.diagnose", False),
    (["query", "cost", "SELECT 1", "--force"], "query", False),
    (["data", "upload", "demo", "--file", "data.csv", "--dry-run"], "data.upload", False),
    (["semantic", "package", "delete", "demo", "--expected-spec-id", "id"], "semantic.delete", False),
    (["semantic", "package", "delete", "demo", "--expected-spec-id", "id", "--yes"], "semantic.delete", True),
    (["permission", "package", "get", "demo", "--project", "example"], "meta.package-describe", False),
    (["project", "get", "--project", "example"], "meta.project.get", False),
    (["permission", "role", "acl", "get", "demo", "--project", "example", "--object-name", "events"], "auth.role-table-acl", False),
    (["permission", "role", "members", "list", "demo", "--project", "example"], "auth.role-members", False),
])
def test_previews_stay_usable_without_write_flag(arguments, command, requires_write):
    args = cli.build_parser().parse_args(arguments)
    assert cli._requires_write_opt_in(args, command) is requires_write


def test_allow_write_is_not_the_force_flag():
    args = cli.build_parser().parse_args(cli._hoist_global_flags(["query", "run", "DROP TABLE demo", "--allow-write"]))
    assert args.allow_write is True
    assert args.force is False


def test_explicit_write_opt_in_dispatches_only_the_typed_package_target(monkeypatch, tmp_path):
    app = Mock()
    app.native_security.return_value = Envelope(command="meta.package-add-object", status="success", data={})
    monkeypatch.setattr(cli, "MaxCApp", lambda **kwargs: app)
    stdout = io.StringIO()
    assert cli.run([
        "permission", "package", "add-object", "demo", "--project", "example", "--object-type", "table",
        "--object-name", "events", "--schema", "analytics", "--privilege", "select", "--allow-write",
    ], cwd=tmp_path, stdout=stdout, _auto_login_done=True) == 0
    assert json.loads(stdout.getvalue())["status"] == "success"
    app.native_security.assert_called_once_with("meta.package-add-object", "example", "demo",
        object_type="table", object_name="events", schema="analytics", privilege="select")


@pytest.mark.parametrize("target, method, arguments, kwargs", [
    ("role", "create_role", ("demo",), {"project": "example"}),
    ("schema", "create_schema", ("demo",), {"project": "example"}),
    ("package", "execute_security_query", ("CREATE PACKAGE demo",), {"project": "example", "output_json": False}),
])
def test_native_create_uses_only_the_exact_odps_operation(target, method, arguments, kwargs):
    backend = object.__new__(OdpsBackend)
    backend.client = Mock()
    backend.create_named_object(target, "example", "demo")
    getattr(backend.client, method).assert_called_once_with(*arguments, **kwargs)
    assert len(backend.client.mock_calls) == 1


@pytest.mark.parametrize("project, name", [("example", "demo; DROP PACKAGE other"), ("other/project", "demo")])
def test_native_create_rejects_invalid_scope_before_contacting_odps(project, name):
    backend = object.__new__(OdpsBackend)
    backend.client = Mock()
    with pytest.raises(ValidationError):
        backend.create_named_object("package", project, name)
    assert not backend.client.mock_calls


@pytest.mark.parametrize("command, options, statement", [
    ("meta.package-describe", {}, "DESCRIBE PACKAGE demo"),
    ("meta.package-add-object", {"object_type": "table", "object_name": "events", "schema": "analytics", "privilege": "select"},
     "ADD TABLE analytics.events TO PACKAGE demo WITH PRIVILEGES Select"),
    ("meta.package-remove-object", {"object_type": "resource", "object_name": "test.jar"}, "REMOVE RESOURCE test.jar FROM PACKAGE demo"),
    ("meta.package-remove-object", {"object_type": "table", "object_name": "events", "schema": "analytics"},
     "REMOVE TABLE analytics.events FROM PACKAGE demo"),
    ("auth.grant-table-acl", {"object_name": "events", "privilege": "select"}, "GRANT Select ON TABLE events TO ROLE demo"),
    ("auth.revoke-table-acl", {"object_name": "events", "privilege": "describe"}, "REVOKE Describe ON TABLE events FROM ROLE demo"),
    ("auth.role-table-acl", {"object_name": "events"}, "SHOW GRANTS FOR ROLE demo ON TABLE events"),
    ("auth.grant-role-member", {"principal": "ALIYUN$1001"}, "GRANT demo TO `ALIYUN$1001`"),
    ("auth.revoke-role-member", {"principal": "RAM$1001:alice"}, "REVOKE demo FROM `RAM$1001:alice`"),
])
def test_native_security_uses_the_explicit_project_and_one_statement(command, options, statement):
    project = SimpleNamespace(run_security_query=Mock(return_value="source result"), AuthQueryInstance=type("AuthQueryInstance", (), {}))
    client = Mock()
    client.get_project.return_value = project
    assert execute_security_operation(client, command, "example", "demo", **options) == "source result"
    client.get_project.assert_called_once_with("example")
    project.run_security_query.assert_called_once_with(statement, schema=options.get("schema"), output_json=False)


def test_native_role_members_uses_odps_membership_read():
    client = Mock()
    client.list_role_users.return_value = [SimpleNamespace(display_name="ALIYUN$1001")]
    assert execute_security_operation(client, "auth.role-members", "example", "demo") == ["ALIYUN$1001"]
    client.list_role_users.assert_called_once_with("demo", project="example")


@pytest.mark.parametrize("command, options", [
    ("meta.package-add-object", {"object_type": "table", "object_name": "*"}),
    ("meta.package-add-object", {"object_type": "table", "object_name": "other.events"}),
    ("meta.package-add-object", {"object_type": "project", "object_name": "other"}),
    ("meta.package-add-object", {"object_type": "table", "object_name": "events"}),
    ("meta.package-add-object", {"object_type": "resource", "object_name": "sample.jar", "privilege": "select"}),
    ("auth.grant-table-acl", {"object_name": "events", "privilege": "all"}),
    ("auth.grant-role-member", {"principal": "ALIYUN$alice`; SELECT 1"}),
])
def test_native_security_rejects_wildcards_cross_project_and_unbounded_permissions(command, options):
    client = Mock()
    with pytest.raises(ValidationError):
        execute_security_operation(client, command, "example", "demo", **options)
    assert not client.mock_calls


@pytest.mark.parametrize("command, options, expected", [
    ("meta.project.update-description", {"description": "A & <B>"},
     "<Project><Name>example</Name><Comment>A &amp; &lt;B&gt;</Comment></Project>"),
    ("meta.project.update-properties", {"key": "odps.sql.validate.orderby.limit", "value": "false"},
     "<Project><Name>example</Name><Properties><Property><Name>odps.sql.validate.orderby.limit</Name>"
     "<Value>false</Value></Property></Properties></Project>"),
])
def test_project_write_sends_only_the_requested_native_patch_without_rest_retry(command, options, expected):
    client = Mock()
    client.get_project.return_value.resource.return_value = "/projects/example"
    result = project_operation(client, command, "example", **options)
    assert result == {**options, "verification": "read_back_required"}
    client.get_project.assert_called_once_with("example")
    client.rest.with_retry_enabled.assert_called_once_with(False)
    client.rest.with_retry_enabled.return_value.put.assert_called_once_with(
        "/projects/example", data=expected.encode(), headers={"Content-Type": "application/xml"},
    )
    assert ElementTree.fromstring(expected).findtext("Name") == "example"
    client.get_project.return_value.reload.assert_not_called()


def test_project_readback_preserves_string_and_reports_missing_keys():
    client = Mock()
    project = client.get_project.return_value
    project.comment = "test comment"
    project.properties = {"odps.sql.validate.orderby.limit": "false"}
    assert project_operation(client, "meta.project.get", "example") == {"description": "test comment"}
    project.reload.assert_called_once_with(all_props=False)
    assert project_operation(client, "meta.project.get", "example", key="odps.sql.validate.orderby.limit") == {
        "key": "odps.sql.validate.orderby.limit", "value": "false", "present": True,
    }
    assert project_operation(client, "meta.project.get", "example", key="other.key") == {
        "key": "other.key", "value": None, "present": False,
    }
    assert project.reload.call_args.kwargs == {"all_props": True}
    assert not client.rest.mock_calls


def test_project_write_rejects_unsupported_keys_and_old_retry_surface():
    client = Mock()
    with pytest.raises(ValidationError):
        project_operation(client, "meta.project.update-properties", "example", key="odps.security.ip.whitelist", value="true")
    assert not client.mock_calls
    client.rest = object()
    with pytest.raises(FeatureUnavailableError):
        project_operation(client, "meta.project.update-description", "example", description="change")


@pytest.mark.parametrize("before, expected_calls", [("false", 1), ("true", 0)])
def test_project_model_upgrade_only_calls_the_operator_api_when_needed(monkeypatch, before, expected_calls):
    backend = SimpleNamespace(client=Mock())
    native = Mock(return_value={"value": before})
    api = Mock()
    monkeypatch.setattr("maxc_cli.bootstrap.project_operation", native)
    monkeypatch.setattr("maxc_cli.bootstrap.OperationSources", api)
    command = "meta.project.enable-schema"
    with pytest.raises(ValidationError):
        OdpsBackend.native_project(backend, command, "example", confirm_project="other")
    native.assert_not_called()
    api.assert_not_called()

    OdpsBackend.native_project(backend, command, "example", confirm_project="example")
    native.assert_called_once_with(backend.client, "meta.project.get", "example", key="odps.schema.model.enabled")
    upgrade = api.return_value.enable_project_schema
    assert upgrade.call_count == expected_calls
    if expected_calls:
        upgrade.assert_called_once_with("example")
