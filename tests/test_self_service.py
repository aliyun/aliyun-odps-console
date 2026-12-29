"""Public help, scope and policy tests. Do not connect to a backend."""

import argparse
import io
import shlex
from unittest.mock import Mock

import pytest

from maxc_cli.cli import _command_manifest, _requires_write_opt_in, build_parser
from maxc_cli.commands.public import resolve_command_view
from maxc_cli.commands.registry import _command_name
from maxc_cli.exceptions import ValidationError
from maxc_cli.models import Envelope

pytestmark = pytest.mark.unit


@pytest.fixture(scope="module")
def parser():
    return build_parser()


def parse(parser, line):
    args = parser.parse_args(shlex.split(line))
    resolve_command_view(args)
    return args


def dispatch(args):
    app = Mock()
    app.ops_read.return_value = Envelope(command=args.resolved_command, status="success")
    args.handler(app, args, io.StringIO())
    return app


@pytest.mark.parametrize("line", [
    "network endpoint list", "network link list", "project external list",
    "recovery same-city check-support", "optimize materialized-view auto projects", "tenant get",
])
def test_empty_request_is_implicit(parser, line):
    args = parse(parser, line)
    assert dispatch(args).ops_read.call_args.args[2] == {"section": args.request_section}


def test_properties_and_preview(parser):
    args = parse(parser, "project properties get --project my_proj")
    assert dispatch(args).ops_read.call_args.args[2] == {"section": "properties", "project": "my_proj"}
    args = parse(parser, "data preview --project my_proj --schema sales --table orders --limit 5")
    assert dispatch(args).ops_read.call_args.args[2] == dict(
        section=args.request_section, project="my_proj", table="orders", schemaName="sales", maxItem=5
    )


@pytest.mark.parametrize("line", [
    "project list --file missing", "tenant settings get --file missing",
    "tenant settings get openStorage --view raw",
    "storage recommendations --view tenant-summary --table orders",
    "project list --quota q", "permission role acl get analyst --project p --schema s --view role",
])
def test_reject_unconsumed_flags(parser, line):
    with pytest.raises(ValidationError):
        dispatch(parse(parser, line))


def test_explicit_limit_never_lost(parser, tmp_path):
    path = tmp_path / "jobs.json"
    path.write_text('{"page":{"limit":7}}')
    with pytest.raises(ValidationError):
        dispatch(parse(parser, f"job list --file {path} --limit 1"))


def leaves(parser):
    if parser.get_default("handler"):
        yield parser
    for action in parser._actions:
        if isinstance(action, argparse._SubParsersAction):
            for child in action.choices.values():
                yield from leaves(child)


def test_analysis_flags(parser):
    for leaf in leaves(parser):
        if leaf.get_default("public_command") in {"query.cost", "query.explain", "query.validate"}:
            text = leaf.format_help()
            for flag in ("--output", "--wait", "--mcqa", "--cursor", "--page-size", "--quota", "--dry-run"):
                assert flag not in text


def example_lines(leaf):
    for line in leaf.format_help().splitlines()[2:]:
        line = line.strip()
        if line == leaf.prog or line.startswith(leaf.prog + " "):
            yield line


@pytest.mark.parametrize("entry", ["maxc", "aliyun maxc"])
def test_every_live_command_has_a_safe_discovery_sample(monkeypatch, entry):
    """Check actual help, including examples generated per view, not a separate sample index."""
    monkeypatch.setenv("MAXC_CLI_NAME", entry)
    root = build_parser()
    paths = {item["command"] for item in _command_manifest(root)["commands"]}
    seen = set()
    for leaf in leaves(root):
        path = leaf.get_default("public_command")
        assert leaf.prog == entry + " " + path.replace(".", " ")
        ordinary = False
        views = set()
        for line in example_lines(leaf):
            argv = shlex.split(line)[len(entry.split()):]
            assert not {"-h", "--help", "--secret-access-key"}.intersection(argv), line
            args = root.parse_args(argv)
            resolve_command_view(args)
            assert args.public_command == path, line
            if _requires_write_opt_in(args, _command_name(args)):
                assert args.allow_write, line
            if path in {
                "semantic.package.create", "semantic.package.apply", "semantic.package.publish",
                "semantic.package.delete", "semantic.suggestions.apply",
            }:
                assert args.yes and args.allow_write, line
            if path == "data.upload" and not ordinary:
                assert args.dry_run, line
            if {"--request-json", "--request-file", "--stdin"}.intersection(argv):
                continue
            if path == "catalog.function.publish":
                # This file is the artifact itself, never a structured request.
                assert args.dry_run and not args.allow_write and args.file.endswith((".py", ".jar")), line
                assert args.publish_project and args.schema and args.class_name, line
            elif "--file" in argv and path not in {"query.run", "query.submit", "data.upload"}:
                continue
            ordinary = True
            views.add(getattr(args, "command_view", None))
        assert ordinary, path
        assert set(leaf.get_default("command_views") or {}) <= views, path
        seen.add(path)
    assert seen == paths


def test_each_detail_example_round_trips_through_the_source_contract(parser, monkeypatch):
    from maxc_cli.contracts.detail_routes import SOURCES
    from maxc_cli.workflows.operation_details import read_details

    class ReachedSource(Exception):
        pass

    class Source:
        region = "cn-hangzhou"
        internal = False

        def __getattr__(self, name):
            raise ReachedSource

    monkeypatch.setenv("MAXCOMPUTE_STORAGE_ESTIMATE_LOOKUP_ONLY_SUPPORTED", "1")
    for leaf in leaves(parser):
        routes = leaf.get_default("detail_views")
        if not routes:
            continue
        checked = set()
        for line in example_lines(leaf):
            args = parse(parser, line.removeprefix("maxc "))
            view = getattr(args, "command_view", None)
            if view not in routes or getattr(args, "key", None):
                continue
            command, operation, request = dispatch(args).ops_read.call_args.args
            assert request["section"] in SOURCES[operation], line
            with pytest.raises(ReachedSource):
                read_details(Source(), operation, request.copy())
            checked.add(view)
        assert checked == set(routes), leaf.prog


def test_filter_window_and_cursor_scope(parser):
    from datetime import datetime, timedelta

    args = parse(parser, "job list --project p --status running")
    app = dispatch(args)
    request = app.ops_read.call_args.args[2]
    window = request["window"]
    assert request["filters"] == {"status": "running"}
    assert datetime.fromisoformat(window["end"]) - datetime.fromisoformat(window["start"]) == timedelta(days=1)
    assert app.ops_read.return_value.metadata["window"] == window
    for line in ("job list --cursor abc", "job list --start 2026-01-01", "job list --end 2026-01-02"):
        with pytest.raises(ValidationError):
            dispatch(parse(parser, line))


def test_diagnosis_arguments_and_policy(parser):
    args = parse(parser, "job diagnose j --project p --native-rules")
    assert _requires_write_opt_in(args, "job.diagnose")
    app = Mock()
    app.job_diagnose_request.return_value = Envelope(command="job.diagnose", status="success")
    args.handler(app, args, io.StringIO())
    assert app.job_diagnose_request.call_args.args[0] == {"instance_id": "j", "project": "p", "source": "native_rules"}
    args = parse(parser, "job diagnose j --project p --diagnosis-id receipt")
    assert not _requires_write_opt_in(args, "job.diagnose")
    args = parse(parser, "job diagnose --project p --question why --depth deep --constraint fast "
                         "--logview-url https://example.com/job --related-job p j --reference-job p baseline")
    assert _requires_write_opt_in(args, "job.diagnose")
    args.handler(app, args, io.StringIO())
    assert app.job_diagnose_request.call_args.args[0] == {
        "question": "why", "project": "p", "depth": "deep", "constraints": ["fast"],
        "logview_url": "https://example.com/job", "reference_job": {"project": "p", "instance_id": "baseline"},
        "related_jobs": [{"project": "p", "instance_id": "j"}],
    }


@pytest.mark.parametrize("verb,section", [("describe", "structure"), ("freshness", "latest_partition")])
def test_batch_tables(parser, verb, section):
    from maxc_cli.commands.meta import _table_request

    command = f"catalog table {verb} --table orders --table users --project p --schema s --section {section}"
    assert _table_request(parse(parser, command)) == {
        "targets": [dict(kind="table", name=name, project="p", schema="s") for name in ("orders", "users")],
        "sections": [section],
    }
    with pytest.raises(ValidationError):
        _table_request(parse(parser, command + " --stdin"))


@pytest.mark.parametrize("verb,flags,kind,names,sections", [
    ("describe", "--project p --table orders --table customers --section structure", "table", ["orders", "customers"], ["structure"]),
    ("freshness", "--project p --table orders --section freshness", "table", ["orders"], ["freshness"]),
    ("describe", "--target-project demo --target-project other", "project", ["demo", "other"], ["properties"]),
])
def test_batch_entrypoint(monkeypatch, tmp_path, verb, flags, kind, names, sections):
    from maxc_cli import cli

    app = Mock()
    method = getattr(app, "meta_" + verb + "_batch")
    method.return_value = Envelope(command="meta." + verb, status="success", data={"complete": True})
    monkeypatch.setattr(cli, "MaxCApp", Mock(return_value=app))
    monkeypatch.setattr(cli, "_auth_seems_configured", lambda *a, **kw: True)
    result = cli.run(["catalog", "table", verb, *flags.split(), "--json"], cwd=tmp_path, stdout=io.StringIO())
    assert result == 0
    scope = {"project": "p"} if kind == "table" else {}
    method.assert_called_once_with({"targets": [{"kind": kind, "name": n, **scope} for n in names], "sections": sections})


@pytest.mark.parametrize("conflict", ["orders", "--table orders", "--schema s", "--project p", "--stdin",
                                       "--file request.json", "--section structure", "--full", "--metadata-only"])
def test_project_batch_does_not_ignore_other_targets(parser, conflict):
    args = parse(parser, "catalog table describe --target-project p " + conflict)
    with pytest.raises(ValidationError):
        dispatch(args)
