"""Exercise public write examples without credentials, clients or remote writes."""

import argparse
import json
import os
import shlex
import subprocess
import sys
from io import StringIO
from pathlib import Path
from unittest.mock import Mock, patch

import pytest

from maxc_cli.cli import build_parser, run
from maxc_cli.commands.layout import public_name
from maxc_cli.contracts.resource_writes import OPS_WRITES, ops_write_schemas
from maxc_cli.exceptions import ValidationError
from maxc_cli.models import Envelope
from maxc_cli.workflows.operation_writes import (
    _request_parts,
    _require_exact_confirmation,
    _validators,
)

pytestmark = pytest.mark.unit


def test_public_write_help_without_config(tmp_path):
    src = Path(__file__).resolve().parents[1] / "src"
    result = subprocess.run(
        [sys.executable, "-m", "maxc_cli", "project", "create", "-h"],
        cwd=tmp_path, env={"PYTHONPATH": str(src), "HOME": str(tmp_path), "USERPROFILE": str(tmp_path),
                           "PATH": os.environ["PATH"], "PYTHONIOENCODING": "utf-8"},
        capture_output=True, encoding="utf-8", check=True, timeout=30,
    )
    assert "--project" in result.stdout and "--default-quota" in result.stdout
    assert "--request-file" not in result.stdout.split("Example\n", 1)[1].splitlines()[0]


@pytest.fixture(scope="module")
def parser():
    return build_parser()


def example(parser, command):
    leaf = parser
    for part in public_name(command).split("."):
        sub = next(item for item in leaf._actions if isinstance(item, argparse._SubParsersAction))
        leaf = sub.choices[part]
    line = leaf.format_help().split("Example\n", 1)[1].splitlines()[0]
    assert line.strip().startswith(leaf.prog + " ")
    assert "--allow-write" in line and "--request-" not in line
    return shlex.split(line)[len(shlex.split(parser.prog)):]


def dispatch(args):
    app = Mock()
    for fn in (app.ops_write, app.native_create, app.native_project):
        fn.return_value = Envelope(command=args.resolved_command, status="success")
    # Check flag mapping before the snapshot read covered by test_quota_plan_flags.
    with patch("maxc_cli.workflows.operation_writes.complete_quota_plan", lambda backend, command, body: body):
        args.handler(app, args, StringIO())
    return app


@pytest.mark.parametrize("command", OPS_WRITES)
def test_named_examples_accept_only_deliberate_writes(parser, command):
    argv = example(parser, command)
    args = parser.parse_args(argv)
    assert args.resolved_command == command
    assert getattr(args, "project", None) is None
    app = dispatch(args)
    if app.ops_write.called:
        actual, request = app.ops_write.call_args.args
        assert actual == command
        op = OPS_WRITES[actual]
        _validators()[op.contract].validate(request)
        _require_exact_confirmation(request)
        _request_parts(op, request, "cn-hangzhou")
    else:
        assert app.native_create.called or app.native_project.called
    argv.remove("--allow-write")
    stdout = StringIO()
    assert run(argv, stdout=stdout, stderr=StringIO()) == 2
    assert json.loads(stdout.getvalue())["error"]["code"] == "WRITE_OPT_IN_REQUIRED"


@pytest.fixture(scope="module")
def legacy_writes():
    fixture = Path(__file__).resolve().parents[1] / "scripts" / "release_e2e" / "pop_cases.json"
    return json.loads(fixture.read_text(encoding="utf-8"))["writes"]


@pytest.mark.parametrize("command", OPS_WRITES)
def test_legacy_payloads_round_trip_without_mixing(parser, command, legacy_writes, tmp_path):
    name = public_name(command)
    request = legacy_writes[name]["request"]
    op = OPS_WRITES[command]
    _validators()[op.contract].validate(request)
    _require_exact_confirmation(request)
    _request_parts(op, request, "cn-hangzhou")
    raw = json.dumps(request)
    path = tmp_path / "legacy.json"
    path.write_text(raw, encoding="utf-8")
    for flag, source in (("--request-json", raw), ("--request-file", str(path))):
        args = parser.parse_args([*name.split("."), flag, source, "--allow-write", "--json"])
        dispatch(args).ops_write.assert_called_once_with(command, request)
        with pytest.raises(ValidationError, match="combine"):
            dispatch(parser.parse_args([*example(parser, command), flag, source]))


def test_manifest_lists_business_arguments_and_preserves_legacy_schemas():
    stdout = StringIO()
    assert run(["agent", "manifest", "--json"], stdout=stdout) == 0
    entries = {row["command"]: row for row in json.loads(stdout.getvalue())["data"]["commands"]}
    for command, op in OPS_WRITES.items():
        entry = entries[public_name(command)]
        assert entry["request_schema"] == ops_write_schemas()[op.contract]
        assert any(item.get("required_flag") == "--allow-write" for item in entry["effects"])
        flags = {flag for arg in entry["arguments"] for flag in arg["flags"]}
        assert {"--request-file", "--request-json"} <= flags
        assert flags - {"--allow-write", "--request-file", "--request-json", "--json"}
    args = entries["permission.role.members.update"]["arguments"]
    assert next(a for a in args if "--add-user" in a["flags"])["multiple"]


@pytest.mark.parametrize(("line", "expected"), [
    ("project create --project p --default-quota q --retention-days 0 --allow-full-scan false",
     {"project_name": "p", "default_quota": "q", "properties": {"retention_days": 0, "allow_full_scan": False}}),
    ("project properties update --project p --enable-tiered-storage false",
     {"project_name": "p", "settings": {"enable_tiered_storage": False}}),
    ("permission project security update --project p --using-acl false --label-security true",
     {"project_name": "p", "using_acl": False, "label_security": True}),
    ("permission role members update --project p --role r --add-user a --add-user b --remove-user c",
     {"project_name": "p", "role_name": "r", "add_user_names": ["a", "b"], "remove_user_names": ["c"]}),
    ("permission role create r --project p --grant table s.orders Select,Describe",
     {"project_name": "p", "role_name": "r", "acl": {
         "table": [{"schema_name": "s", "name": "orders", "actions": ["Select", "Describe"]}]}}),
    ("permission package update --project p --package pkg --allow-project qa:2 --remove-resource table s.orders",
     {"project_name": "p", "package_name": "pkg", "add": {"allowed_project_list": [{"project_name": "qa", "label": "2"}]},
      "remove": {"resource_list": {"table": [{"schema_name": "s", "name": "orders"}]}}}),
    ("storage lifecycle update --project p --table t --low-frequency-after-access 30 --longterm-after-tier-modification 90",
     {"project_name": "p", "table_name": "t", "tier_to_low_frequency": {"days_after_last_access_greater_than": 30},
      "tier_to_longterm": {"days_after_last_tier_modification_greater_than": 90}}),
    ("storage tier set --project p --table t1 --table t2 --tier longterm --partition ds=20260101",
     {"project_name": "p", "items": [{"table_name": name, "partition_spec": "ds=20260101", "storage_tier": "longterm"}
                                      for name in ("t1", "t2")]}),
    ("quota schedule update --quota q --daily 08:00 UTC+8 day --once night",
     {"quota_nickname": "q", "schedules": [{"type": "daily", "condition": {"at": "08:00"}, "timezone": "UTC+8",
                                           "plan": "day"}, {"type": "once", "plan": "night"}]}),
    ("quota schedule update --quota q --clear", {"quota_nickname": "q", "schedules": []}),
    ("quota plan update --quota q --plan day --child etl FUXI_OFFLINE 0 10",
     {"quota_nickname": "q", "plan_name": "day", "plan": {"name": "day", "quota": {
         "nick_name": "q", "sub_quotas": [{"nick_name": "etl", "type": "FUXI_OFFLINE",
                                           "parameter": {"min_cu": 0, "max_cu": 10}}]}}}),
    ("quota routing-rule update --quota q --rule daily --mode NORMAL --project p --project p2 --priority-range 1 5",
     {"quota_nickname": "q", "rule_name": "daily", "rule": {
         "mode": "NORMAL", "name": "daily", "project_names": ["p", "p2"], "priority_range": [1, 5]}}),
])
def test_exact_business_payloads(parser, line, expected):
    args = parser.parse_args([*shlex.split(line), "--allow-write", "--json"])
    dispatch(args).ops_write.assert_called_once_with(args.resolved_command, expected)
    _validators()[OPS_WRITES[args.resolved_command].contract].validate(expected)


@pytest.mark.parametrize("line", [
    "project create --project p",
    "project properties update --project p --key odps.sql.validate.orderby.limit --value true --allow-full-scan false",
    "permission role update --project p --role r",
    "permission role update --project p --role r --grant bogus s.orders Select",
    "permission role update --project p --role r --grant table .orders Select",
    "permission package update --project p --package pkg --allow-project qa:oops",
    "permission package create pkg --project p --install --add-resource table t",
    "network project ip-allowlist update --project p --acknowledge-wide-public-cidr-risk",
    "recovery same-city create --project p",
    "recovery cross-region create --project p --backup-region cn-hangzhou",
    "quota sub-quota batch-update --quota q --create child FUXI_OFFLINE 10 0",
    "quota schedule update --quota q",
    "quota plan update --quota q --plan day --child etl FUXI_OFFLINE 0 10 --child etl FUXI_OFFLINE 0 10",
    "quota schedule update --quota q --once day --clear",
    "schedule maxagent update --task-id task_123",
    "schedule maxagent trigger --task-id task_123",
])
def test_incomplete_or_conflicting_arguments_do_not_dispatch(parser, line):
    args = parser.parse_args([*shlex.split(line), "--allow-write", "--json"])
    app = Mock()
    with pytest.raises(ValidationError):
        args.handler(app, args, StringIO())
    assert not app.mock_calls


@pytest.mark.parametrize("command", [
    "meta.disaster-recovery.delete", "meta.replication.delete", "meta.network-link.delete", "quota.plan.delete",
    "quota.routing-rule.delete", "schedule.trigger", "schedule.delete",
])
def test_confirmation_is_not_derived_from_target(parser, command):
    argv = example(parser, command)
    index = next(i for i, value in enumerate(argv) if value.startswith("--confirm-"))
    argv[index + 1] = "different"
    request = dispatch(parser.parse_args(argv)).ops_write.call_args.args[1]
    with pytest.raises(ValidationError, match="exact original"):
        _require_exact_confirmation(request)


@pytest.mark.parametrize(("options", "old", "new"), [
    (["--from-empty", "--new-address", "example.com:443"], [], ["example.com:443"]),
    (["--old-address", "example.com:443", "--clear"], ["example.com:443"], []),
    (["--old-address", "a:443", "--old-address", "b:443", "--new-address", "c:443"],
     ["a:443", "b:443"], ["c:443"]),
])
def test_outbound_lists_require_explicit_empty_sides(parser, options, old, new):
    args = parser.parse_args(["network", "project", "egress", "update", "--project", "p", *options, "--allow-write"])
    call = dispatch(args).ops_write.call_args.args
    _, body = _request_parts(OPS_WRITES[call[0]], call[1], "cn-shanghai")
    assert json.loads(body) == {"oldAddressList": old, "newAddressList": new}


@pytest.mark.parametrize("options", [
    ["--old-address", "example.com:443"], ["--new-address", "example.com:443"],
    ["--from-empty", "--clear"], ["--from-empty", "--old-address", "a:443", "--new-address", "b:443"],
    ["--old-address", "a:443", "--new-address", "b:443", "--clear"],
])
def test_outbound_rejects_implicit_or_conflicting_lists(parser, options):
    args = parser.parse_args(["network", "project", "egress", "update", "--project", "p", *options, "--allow-write"])
    with pytest.raises(ValidationError):
        dispatch(args)


@pytest.mark.parametrize(("options", "expected"), [
    (["--clear-ip"], {"ipList": ""}),
    (["--clear-vpc-ip"], {"vpcIpList": ""}),
    (["--clear-vpc-ip", "--clear-ip"], {"ipList": "", "vpcIpList": ""}),
    (["--ip", "192.0.2.1", "--clear-vpc-ip"], {"ipList": "192.0.2.1", "vpcIpList": ""}),
])
def test_explicit_ip_list_clear_preserves_other_fields(parser, options, expected):
    args = parser.parse_args(["network", "project", "ip-allowlist", "update", "--project", "p", *options, "--allow-write"])
    key, payload = dispatch(args).ops_write.call_args.args
    _, body = _request_parts(OPS_WRITES[key], payload, "cn-shanghai")
    assert json.loads(body) == {"ipWhiteList": expected}


@pytest.mark.parametrize("name", ["ip", "vpc-ip"])
def test_ip_list_clear_rejects_conflicts(parser, name):
    args = parser.parse_args(["network", "project", "ip-allowlist", "update", "--project", "p",
                              "--" + name, "192.0.2.1", "--clear-" + name, "--allow-write"])
    with pytest.raises(ValidationError):
        dispatch(args)
