import json
from io import StringIO
from unittest.mock import Mock

import pytest

from maxc_cli import cli
from maxc_cli.commands.layout import GROUPS
from maxc_cli.models import Envelope


@pytest.mark.parametrize(
    "argv",
    [
        ["meta", "list-functions"],
        ["schedule", "list"], ["docs", "ask"], ["kb", "ask"],
        ["agent", "skill"], ["mcp", "serve"],
    ],
)
def test_retired_paths_fail_before_app_setup(monkeypatch, argv):
    create_app = Mock()
    monkeypatch.setattr(cli, "MaxCApp", create_app)
    output = StringIO()
    assert cli.run([*argv, "--json"], stdout=output) == 2
    assert json.loads(output.getvalue())["error"]["code"] == "ARGUMENT_ERROR"
    create_app.assert_not_called()


def test_public_manifest_matches_the_approved_group_set():
    manifest = cli._command_manifest(cli.build_parser())
    names = {entry["command"] for entry in manifest["commands"]}
    assert len(names) == 239
    assert {"dataworks.instance.trace", "dataworks.instance.compare"} <= names
    assert {"quota.ha-restore.plan", "permission.execute"} <= names
    assert {name.split(".")[0] for name in names} == set(GROUPS)
    assert {"knowledge.ask", "knowledge.search", "permission.can-i", "query.run", "recovery.same-city.progress"} <= names


def test_project_inventory_view_maps_scope_flags(monkeypatch):
    app = Mock()
    app.ops_read.return_value = Envelope(command="original", status="success", data={"projects": []})
    monkeypatch.setattr(cli, "MaxCApp", lambda **kwargs: app)
    output = StringIO()
    argv = [
        "project", "list", "--view", "inventory", "--prefix", "bird",
        "--limit", "2", "--cursor", "next-page", "--json",
    ]
    assert cli.run(argv, stdout=output) == 0
    assert app.ops_read.call_args.args[1:] == (
        "project_controls_get",
        {"section": "project-inventory", "prefix": "bird", "page": {"limit": 2, "cursor": "next-page"}},
    )


def test_catalog_view_rejects_scope_flags_instead_of_sending_an_empty_request(monkeypatch):
    app = Mock()
    monkeypatch.setattr(cli, "MaxCApp", lambda **kwargs: app)
    output = StringIO()
    assert cli.run(["catalog", "table", "describe", "fixture", "--view", "catalog", "--json"], stdout=output) == 1
    assert json.loads(output.getvalue())["error"]["code"] == "VALIDATION_ERROR"
    app.ops_read.assert_not_called()


@pytest.mark.parametrize(
    "command, options, payload, operation, expected_request",
    [
        ("recovery.same-city.progress", [], {"project": "fixture"}, "resilience_get",
         {"project": "fixture", "section": "disaster-progress"}),
        ("permission.role.acl.get", ["--view", "role"], {"project": "fixture", "roleName": "reader"},
         "audit_details_get", {"project": "fixture", "roleName": "reader", "section": "role-acl"}),
        ("billing.instance.get", [], {"instanceId": "fixture", "billingCycle": "2026-01"}, "billing_actual_query",
         {"instanceId": "fixture", "billingCycle": "2026-01", "kind": "instance"}),
    ],
)
def test_public_name_preserves_the_exact_request_and_sets_receipt_name(
    monkeypatch, tmp_path, command, options, payload, operation, expected_request,
):
    app = Mock()
    app.ops_read.return_value = Envelope(command="original", status="success", data={"proof": "fixture"})
    monkeypatch.setattr(cli, "MaxCApp", lambda **kwargs: app)
    path = tmp_path / "request.json"
    path.write_text(json.dumps(payload))
    output = StringIO()
    assert cli.run([*command.split("."), *options, "--file", str(path), "--json"], stdout=output) == 0
    assert app.ops_read.call_args.args[1:] == (operation, expected_request)
    envelope = json.loads(output.getvalue())
    assert envelope["command"] == command.replace(".", " ")
    assert envelope["data"] == {"proof": "fixture"}
