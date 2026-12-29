"""Offline checks for the option-only read commands and the requests they send."""

import argparse
import shlex
from io import StringIO
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from maxc_cli.cli import build_parser
from maxc_cli.commands import query_options, resource
from maxc_cli.commands.public import resolve_command_view
from maxc_cli.exceptions import ValidationError

pytestmark = pytest.mark.unit


@pytest.fixture(scope="module")
def parser():
    return build_parser()


def dispatch(parser, monkeypatch, line):
    args = parser.parse_args(shlex.split(line))
    resolve_command_view(args)
    app = SimpleNamespace(ops_read=Mock(), config=SimpleNamespace(default_project="default_project"))
    monkeypatch.setattr(resource, "_emit_envelope", Mock())
    args.handler(app, args, StringIO())
    app.ops_read.assert_called_once()
    return app.ops_read.call_args.args


def test_all_query_examples_dispatch_with_ordinary_options(parser, monkeypatch):
    assert len(query_options.QUERIES) == 46
    for path in query_options.QUERIES:
        leaf = parser
        for name in path.split("."):
            subcommands = next(a for a in leaf._actions if isinstance(a, argparse._SubParsersAction))
            leaf = subcommands.choices[name]
        examples = [line.strip() for line in leaf.format_help().splitlines()
                    if line.strip().startswith(leaf.prog + " ") and "[--flags" not in line]
        assert examples, path
        for line in examples:
            assert "--file" not in line and "--stdin" not in line
            _, _, request = dispatch(parser, monkeypatch, line[len(parser.prog) + 1:])
            assert isinstance(request, dict), line
            assert not any(key.startswith("op_") for key in request)


WINDOW = "--start 2026-01-01T00:00:00Z --end 2026-01-02T00:00:00Z"
BOUNDS = {"start": "2026-01-01T00:00:00Z", "end": "2026-01-02T00:00:00Z"}


@pytest.mark.parametrize(("line", "expected"), [
    ("job anomaly list --project demo --instance-id inst --type time --type cpu --asc " + WINDOW,
     {"project": "demo", "instanceIds": ["inst"], "types": ["time", "cpu"], "asc": True, "window": BOUNDS}),
    ("job count --scope principal --status failed --status cancelled " + WINDOW,
     {"scope": "principal", "statuses": ["failed", "cancelled"], "window": BOUNDS}),
    ("job top --quota child --parent pool --metric cpu --status running --job-type SQL "
     "--instance-id a --instance-id b --limit 4 " + WINDOW,
     {"quota": {"name": "child", "parent": {"name": "pool"}}, "metric": "cpu",
      "filters": {"status": "running", "jobType": "SQL", "instanceIds": ["a", "b"]},
      "page": {"limit": 4}, "window": BOUNDS}),
    ("job evidence --instance inst --sections mv-refresh --view-schema sales --view-name report",
     {"target": {"project": "default_project", "instanceId": "inst"}, "sections": ["mv-refresh"],
      "view": {"schema": "sales", "name": "report"}}),
    ("job metrics --scope principal --metric input_bytes --metric duration_p90 " + WINDOW,
     {"scope": "principal", "metrics": ["input_bytes", "duration_p90"], "window": BOUNDS}),
    ("quota get --name child --parent pool --section detail",
     {"quota": {"name": "child", "parent": {"name": "pool"}}, "sections": ["detail"]}),
    ("quota metrics --quota pool --metric memory --grain minute --summary " + WINDOW,
     {"quota": {"name": "pool"}, "metrics": ["memory"], "grain": "minute", "summary": True, "window": BOUNDS}),
    ("data tunnel metrics --quota default --project p --metric request " + WINDOW,
     {"quota": {"name": "default"}, "project": "p", "metrics": ["request"], "grain": "timeseries", "window": BOUNDS}),
    ("data tunnel metrics --project p --summary slot " + WINDOW,
     {"project": "p", "metric": "slot", "window": BOUNDS}),
    ("optimize sql credits --biz-date 20260101", {"section": "credits", "bizDate": "20260101"}),
    ("optimize sql savings-ranking --biz-date 20260101 --limit 1200",
     {"section": "savings-ranking", "bizDate": "20260101", "limit": 1200}),
    ("optimize sql stats --biz-date 20260101 --include-daily-summary",
     {"section": "stats", "bizDate": "20260101", "includeDailySummary": True}),
    ("billing daily-summary --project-id my_proj --group-by project --top-n 4 --start 2026-01-01 --end 2026-01-02",
     {"scope": {"kind": "source_project_id", "name": "my_proj"}, "window": {"start": "2026-01-01", "end": "2026-01-02"},
      "groupBy": ["project"], "topN": 4}),
    ("billing instance get --billing-cycle 2026-01 --instance-id i --limit 5",
     {"kind": "instance", "billingCycle": "2026-01", "instanceId": "i", "page": {"limit": 5}}),
    ("permission audit project --project p --project q --dimension trusted",
     {"projects": ["p", "q"], "dimensions": ["trusted"]}),
    ("permission user permissions --principal p:alice --principal q:bob --detail-level full",
     {"principals": [{"project": "p", "userName": "alice"}, {"project": "q", "userName": "bob"}],
      "detailLevel": "full"}),
    ("storage usage --project p --schema sales --table events --date 20260101",
     {"scope": {"kind": "table", "project": "p", "schema": "sales", "name": "events"}, "date": "20260101"}),
    ("storage trend --scope principal --date 20260101",
     {"scope": {"kind": "principal"}, "date": "20260101", "metric": "size", "aggregation": "type"}),
    ("schedule maxagent runs --task-id t --limit 3", {"section": "executions", "taskId": "t", "limit": 3}),
    ("schedule maxcompute list --project p --task-name-prefix daily_ --sort-field createTime --order asc",
     {"project": "p", "taskNamePrefix": "daily_", "sortField": "createTime", "order": "asc"}),
])
def test_option_requests(parser, monkeypatch, line, expected):
    assert dispatch(parser, monkeypatch, line)[2] == expected


@pytest.mark.parametrize("line", [
    "job count --scope principal --start 2026-01-01",
    "job evidence --instance inst --sections mv-refresh",
    "job top --scope principal --project p --metric duration " + WINDOW,
    "job metrics --scope principal --metric input_bytes --metric input_bytes " + WINDOW,
    "quota get --parent pool",
    "quota metrics --parent pool --metric cpu " + WINDOW,
    "quota list --kind tunnel --project p",
    "permission audit project --project p --dimension actionTrail",
    "permission user permissions --principal p:alice --project p",
    "data tunnel metrics --quota default --metric throughput --summary slot " + WINDOW,
    "billing estimate --scope principal --limit 2 " + WINDOW,
    "billing metering --section usage --project p " + WINDOW,
    "schedule maxcompute list --project p --order desc",
    "storage usage --scope principal --schema s --date 20260101",
    "storage trend --scope principal --date 20260101 " + WINDOW,
    "storage recommendations --project p --limit 5",
])
def test_conflicts_and_missing_options_suggest_flags(parser, monkeypatch, line):
    with pytest.raises(ValidationError, match="--"):
        dispatch(parser, monkeypatch, line)


@pytest.mark.parametrize(("line", "expected"), [
    ("permission grants list", {"project": "default_project"}),
    ("quota list", {}),
    ("schedule maxagent list", {"section": "list"}),
    ("quota list --kind tunnel --limit 3 --cursor next", {"kind": "tunnel", "page": {"limit": 3, "cursor": "next"}}),
    ("tenant binding list --name pool --type quota", {"name": "pool", "type": "quota", "section": "object"}),
    ("permission user list --project p --details", {"project": "p", "view": "details"}),
    ("storage recommendations --view table --project p --table events --limit 10",
     {"section": "suggestion", "project": "p", "table": "events", "page": {"limit": 10}}),
])
def test_existing_defaults_and_shared_options(parser, monkeypatch, line, expected):
    assert dispatch(parser, monkeypatch, line)[2] == expected


def test_legacy_request_and_conflicting_switch(parser, monkeypatch):
    for line in ("quota metrics", "data tunnel metrics", "permission user list", "optimize sql stats"):
        monkeypatch.setattr("sys.stdin", StringIO('{"project":"legacy"}'))
        payload = dispatch(parser, monkeypatch, line + " --stdin")[2]
        assert payload["project"] == "legacy"
    monkeypatch.setattr("sys.stdin", StringIO('{"project":"legacy"}'))
    with pytest.raises(ValidationError, match="--stdin"):
        dispatch(parser, monkeypatch, "quota metrics --stdin --summary")


def test_fixed_operation_selection(parser, monkeypatch):
    assert dispatch(parser, monkeypatch, "job evidence --instance i --sections rules")[1] == "job_rule_check"
    command = "data tunnel metrics --project p --summary slot " + WINDOW
    assert dispatch(parser, monkeypatch, command)[1] == "tunnel_metrics_summary"


@pytest.mark.parametrize(("line", "expected"), [
    ("job quota-usage --project demo --instance i --summary", {"project": "demo", "instanceId": "i", "summary": True}),
    ("job compare --project demo --instance i --reference j", {"project": "demo", "instanceId": "i", "reference": "j"}),
    ("quota distribution --quota pool --at 2026-01-01T00:00:00Z --project demo --instance i",
     {"project": "demo", "instanceId": "i", "quota": {"name": "pool"}, "at": "2026-01-01T00:00:00Z"}),
    ("data tunnel detail --project demo --metric request_detail --group-by table --group-by operation "
     "--operation download --table orders " + WINDOW,
     {"project": "demo", "metric": "request_detail", "groupList": ["table", "operation"],
      "tableList": ["orders"], "operationList": ["download"], "window": BOUNDS}),
    ("quota metrics --quota pool --metric cpu --aggregation avg --interval 300 --threshold 8 --summary " + WINDOW,
     {"quota": {"name": "pool"}, "metrics": ["cpu"], "aggregation": "avg", "interval": 300, "summary": True,
      "threshold": "8", "window": BOUNDS}),
])
def test_diagnostic_flags(parser, monkeypatch, line, expected):
    assert dispatch(parser, monkeypatch, line)[2] == expected
