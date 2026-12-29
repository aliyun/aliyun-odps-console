"""Internal mode: help hides public-cloud-only commands without blocking them."""

import pytest

pytestmark = pytest.mark.unit

import argparse
from io import StringIO
from types import SimpleNamespace
from unittest.mock import Mock

from maxc_cli import cli
from maxc_cli.availability import (
    BSS,
    COMMAND_PLANES,
    DATAWORKS,
    MCP,
    OPS_READ_ROUTES,
    POP,
    UNCLASSIFIED,
    Availability,
    apply_help_visibility,
    command_planes,
    ops_read_planes,
    peek_availability,
)
from maxc_cli.commands.layout import GROUPS
from maxc_cli.config import load_config
from maxc_cli.contracts.resource_writes import OPS_WRITES
from maxc_cli.exceptions import FeatureUnavailableError, ValidationError
from maxc_cli.models import Envelope
from maxc_cli.presentation.help_format import strip_ansi
from maxc_cli.workflows.operation_details import SOURCES
from maxc_cli.workflows.operation_sources import OperationSources

_ENDPOINT_ENVS = (
    "MAXC_CONFIG",
    "MAXCOMPUTE_OPENAPI_ENDPOINT",
    "MAXC_OPS_MAXCOMPUTE_ENDPOINT",
    "MAXCOMPUTE_BSS_ENDPOINT",
    "MAXCOMPUTE_DATAWORKS_ENDPOINT",
    "MAXC_OPS_BSS_ENDPOINT",
    "MAXC_MCP_ENDPOINT",
)


@pytest.fixture(autouse=True)
def clear_endpoint_env(monkeypatch, tmp_path):
    for name in _ENDPOINT_ENVS:
        monkeypatch.delenv(name, raising=False)
    # An NCS login in the developer's global config derives internal mode, so
    # tests that read the discovered config must not see it.
    monkeypatch.setenv("HOME", str(tmp_path))


def _leaves(parser, path=()):
    for action in parser._actions:
        if isinstance(action, argparse._SubParsersAction):
            for name, child in action.choices.items():
                yield from _leaves(child, (*path, name))
    if path and parser.get_default("handler") is not None:
        yield ".".join(path), parser


def _subparsers(parser):
    return next(
        (action for action in parser._actions if isinstance(action, argparse._SubParsersAction)),
        None,
    )


def test_every_ops_read_operation_has_a_route():
    operations = set()
    for _, leaf in _leaves(cli.build_parser()):
        if leaf.get_default("operation") is not None:
            operations.add(leaf.get_default("operation"))
        for defaults, _ in (leaf.get_default("command_views") or {}).values():
            operation = (defaults or {}).get("operation")
            if operation is not None:
                operations.add(operation)
    assert operations
    unclassified = sorted(
        operation for operation in operations
        if operation not in SOURCES and operation not in OPS_READ_ROUTES
    )
    assert unclassified == []


def test_no_command_resolves_to_an_unclassified_plane():
    unclassified = [
        command for command, leaf in _leaves(cli.build_parser())
        if UNCLASSIFIED in command_planes(leaf, command)
    ]
    assert unclassified == []


def test_command_planes_table_only_names_real_non_ops_commands():
    leaves = dict(_leaves(cli.build_parser()))
    assert sorted(set(COMMAND_PLANES) - set(leaves)) == []
    derived = [
        command for command in COMMAND_PLANES
        if leaves[command].get_default("operation") is not None
        or leaves[command].get_default("resolved_command") in OPS_WRITES
    ]
    assert derived == []


def test_public_mode_hides_nothing():
    parser = cli.build_parser()
    summary = apply_help_visibility(parser, Availability())
    assert summary["mode"] == "public"
    assert summary["hidden_commands"] == []
    text = strip_ansi(parser.format_help())
    assert all(group in text for group in GROUPS)


def test_internal_mode_hides_exactly_the_unreachable_commands():
    parser = cli.build_parser()
    internal = Availability(mode="internal")
    summary = apply_help_visibility(parser, internal)
    hidden = set(summary["hidden_commands"])
    leaves = dict(_leaves(parser))

    assert {
        "billing.daily-summary", "billing.instance.get", "job.logview.save",
        "knowledge.ask", "quota.plan.list", "recovery.same-city.list",
        "semantic.package.list", "storage.summary", "tenant.settings.get",
    } <= hidden
    assert {
        "data.preview", "job.diagnose", "permission.can-i", "permission.role.acl.get",
        "project.list", "project.properties.get", "query.run", "quota.list",
        "semantic.annotation.get",
    } <= set(leaves) - hidden
    assert len(hidden) + len(set(leaves) - hidden) == len(leaves)

    for command, leaf in leaves.items():
        reachable = any(internal.reaches(plane) for plane in command_planes(leaf, command))
        assert reachable is (command not in hidden), command


def test_a_fully_unreachable_group_leaves_the_root_listing():
    parser = cli.build_parser()
    apply_help_visibility(parser, Availability(mode="internal"))
    text = strip_ansi(parser.format_help())
    assert "billing" not in text
    assert "recovery" not in text
    assert "Internal mode:" not in text
    assert "storage" in text


def test_a_partially_reachable_group_keeps_its_reachable_commands():
    parser = cli.build_parser()
    apply_help_visibility(parser, Availability(mode="internal"))
    semantic = _subparsers(parser).choices["semantic"]
    listed = {pseudo.dest for pseudo in _subparsers(semantic)._choices_actions}
    assert listed == {"annotation"}
    assert "package" in _subparsers(semantic).choices


def test_hidden_commands_still_parse():
    parser = cli.build_parser()
    apply_help_visibility(parser, Availability(mode="internal"))
    root = _subparsers(parser)
    assert "billing" in root.choices
    billing = _subparsers(root.choices["billing"])
    assert "daily-summary" in billing.choices
    assert "daily-summary" not in {pseudo.dest for pseudo in billing._choices_actions}
    args = parser.parse_args(["billing", "daily-summary", "--json"])
    assert args.public_command == "billing.daily-summary"
    assert args.handler is not None


def test_hidden_command_still_runs_in_internal_mode(monkeypatch, tmp_path):
    config = tmp_path / "config.yaml"
    config.write_text("mode: internal\n", encoding="utf-8")
    app = Mock()
    app.kb_ask.return_value = Envelope(
        command="knowledge.ask", status="success", data={"answer": "ok"},
    )
    monkeypatch.setattr(cli, "MaxCApp", lambda **kwargs: app)
    output = StringIO()
    code = cli.run(
        ["--config", str(config), "knowledge", "ask", "what is MaxCompute", "--json"],
        stdout=output, cwd=tmp_path,
    )
    assert code == 0
    app.kb_ask.assert_called_once()


def test_endpoint_overrides_reveal_pop_bss_and_mcp_but_never_catalog():
    parser = cli.build_parser()
    summary = apply_help_visibility(
        parser,
        Availability(mode="internal", overrides={POP: True, BSS: True, MCP: True}),
    )
    hidden = set(summary["hidden_commands"])
    assert "billing.daily-summary" not in hidden
    assert "billing.instance.get" not in hidden
    assert "knowledge.ask" not in hidden
    assert {"semantic.package.list", "semantic.suggestions.status"} <= hidden


def test_mode_comes_from_config_only(monkeypatch, tmp_path):
    internal = tmp_path / "internal.yaml"
    internal.write_text("mode: internal\n", encoding="utf-8")
    assert peek_availability(["--config", str(internal)]).mode == "internal"
    assert peek_availability([f"--config={internal}"]).mode == "internal"

    monkeypatch.setenv("MAXC_MODE", "internal")
    assert peek_availability([], cwd=tmp_path).mode == "public"


def test_an_unusable_config_falls_back_to_the_public_listing(tmp_path):
    broken = tmp_path / "broken.yaml"
    broken.write_text("mode: hybrid\n", encoding="utf-8")
    assert peek_availability(["--config", str(broken)]).mode == "public"
    assert peek_availability(["--config", str(tmp_path / "missing.yaml")]).mode == "public"


_NCS_LOGIN = "ncs create credential odpsuser --employee-id '123456' -o template -t odpscmd"


def _login_config(tmp_path, body):
    path = tmp_path / "login.yaml"
    path.write_text(body, encoding="utf-8")
    return path


def test_an_ncs_external_login_turns_on_internal_mode(tmp_path):
    path = _login_config(
        tmp_path,
        f"auth:\n  provider: external\n  external:\n    process_command: \"{_NCS_LOGIN}\"\n",
    )
    assert load_config(tmp_path, path).mode == "internal"
    assert peek_availability(["--config", str(path)], cwd=tmp_path).mode == "internal"


def test_an_ncs_login_hides_the_public_cloud_only_commands(tmp_path):
    path = _login_config(tmp_path, f"auth:\n  external:\n    process_command: \"{_NCS_LOGIN}\"\n")
    parser = cli.build_parser()
    summary = apply_help_visibility(
        parser, peek_availability(["--config", str(path)], cwd=tmp_path)
    )
    assert summary["mode"] == "internal"
    assert "billing.daily-summary" in summary["hidden_commands"]
    assert "billing" not in strip_ansi(parser.format_help())


def test_an_absolute_ncs_path_also_turns_on_internal_mode(tmp_path):
    path = _login_config(
        tmp_path,
        "auth:\n  external:\n    process_command: /usr/local/bin/ncs create credential odpsuser\n",
    )
    assert load_config(tmp_path, path).mode == "internal"


def test_another_credential_command_stays_public(tmp_path):
    path = _login_config(
        tmp_path, "auth:\n  external:\n    process_command: my-credential-helper --json\n"
    )
    assert load_config(tmp_path, path).mode == "public"


def test_a_command_that_only_contains_ncs_stays_public(tmp_path):
    path = _login_config(
        tmp_path, "auth:\n  external:\n    process_command: /opt/ncs-tools/bin/credential-helper\n"
    )
    assert load_config(tmp_path, path).mode == "public"


def test_a_legacy_ncs_login_turns_on_internal_mode(tmp_path):
    path = _login_config(
        tmp_path,
        "auth:\n  provider: ncs\n  ncs:\n    account_type: user\n    employee_id: '123456'\n",
    )
    assert load_config(tmp_path, path).mode == "internal"


def test_an_explicit_mode_overrides_the_ncs_login(tmp_path):
    path = _login_config(
        tmp_path, f"mode: public\nauth:\n  external:\n    process_command: \"{_NCS_LOGIN}\"\n"
    )
    assert load_config(tmp_path, path).mode == "public"


def test_an_unusable_mode_still_fails_with_an_ncs_login(tmp_path):
    path = _login_config(
        tmp_path, f"mode: hybrid\nauth:\n  external:\n    process_command: \"{_NCS_LOGIN}\"\n"
    )
    with pytest.raises(ValidationError, match="must be `public` or `internal`"):
        load_config(tmp_path, path)


def test_endpoint_environment_selects_the_reachable_planes(monkeypatch, tmp_path):
    assert peek_availability([], cwd=tmp_path).overrides == {POP: False, BSS: False, DATAWORKS: False, MCP: False}
    monkeypatch.setenv("MAXCOMPUTE_OPENAPI_ENDPOINT", "pop-internal")
    monkeypatch.setenv("MAXCOMPUTE_BSS_ENDPOINT", "bss-internal")
    monkeypatch.setenv("MAXCOMPUTE_DATAWORKS_ENDPOINT", "dw-internal")
    assert peek_availability([], cwd=tmp_path).overrides == {POP: True, BSS: True, DATAWORKS: True, MCP: False}


def test_manifest_reports_availability_without_dropping_hidden_commands():
    parser = cli.build_parser()
    apply_help_visibility(parser, Availability(mode="internal"))
    manifest = cli._command_manifest(parser)
    entries = {entry["command"]: entry for entry in manifest["commands"]}

    assert len(entries) == 277
    assert entries["job.anomaly.list"]["availability"]["planes"] == [POP]
    assert manifest["availability"]["mode"] == "internal"
    assert manifest["availability"]["hidden_commands"] == sorted(
        manifest["availability"]["hidden_commands"]
    )
    assert entries["storage.summary"]["availability"] == {
        "mode": "internal",
        "planes": [POP],
        "reachable": False,
        "listed_in_help": False,
    }
    assert entries["dataworks.instance.compare"]["availability"]["reachable"] is True  # offline files
    assert entries["dataworks.instance.trace"]["availability"]["reachable"] is False
    assert entries["data.preview"]["availability"]["reachable"] is True
    assert entries["data.preview"]["availability"]["listed_in_help"] is True


def test_public_manifest_reports_only_the_mode():
    parser = cli.build_parser()
    apply_help_visibility(parser, Availability())
    manifest = cli._command_manifest(parser)

    assert manifest["availability"] == {"mode": "public"}
    assert all("availability" not in entry for entry in manifest["commands"])


def test_unclassified_ops_read_stays_visible():
    assert ops_read_planes("no_such_operation") == frozenset({UNCLASSIFIED})
    assert Availability(mode="internal").reaches(UNCLASSIFIED) is True


def _sources(region=None, mode="public"):
    backend = SimpleNamespace(
        config=SimpleNamespace(mode=mode),
        settings={"region_name": region},
        client=SimpleNamespace(account=SimpleNamespace(access_id="fixture", secret_access_key="fixture")),
    )
    return OperationSources(backend)


def _signed_sdk(monkeypatch):
    sdk = Mock()
    sdk.return_value.call_api.return_value = {"body": {"data": {}}}
    monkeypatch.setattr("alibabacloud_tea_openapi.client.Client", sdk)
    return sdk


def test_internal_mode_calls_the_selected_host_without_a_region(monkeypatch):
    monkeypatch.setenv("MAXCOMPUTE_OPENAPI_ENDPOINT", "pop-internal")
    sdk = _signed_sdk(monkeypatch)

    _sources(region=None, mode="internal").read("ListEndpointByRegion", "/api/v1/endpoints")

    config = sdk.call_args.args[0]
    assert config.endpoint == "pop-internal"
    assert config.region_id is None


def test_public_mode_still_requires_a_connection_region(monkeypatch):
    sdk = _signed_sdk(monkeypatch)

    with pytest.raises(FeatureUnavailableError, match="MaxCompute connection region"):
        _sources(region=None).read("ListEndpointByRegion", "/api/v1/endpoints")

    sdk.assert_not_called()


def test_internal_mode_without_a_host_reports_the_missing_override(monkeypatch):
    sdk = _signed_sdk(monkeypatch)

    with pytest.raises(FeatureUnavailableError, match="No MaxCompute OpenAPI endpoint") as error:
        _sources(region=None, mode="internal").read("ListEndpointByRegion", "/api/v1/endpoints")

    assert "MAXCOMPUTE_OPENAPI_ENDPOINT" in error.value.suggestion
    assert "MAXC_OPS_MAXCOMPUTE_ENDPOINT" not in error.value.suggestion
    sdk.assert_not_called()
