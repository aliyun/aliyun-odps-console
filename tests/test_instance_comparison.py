"""DataWorks timeline contracts. The subprocess offline case must never need credentials."""

import json
import os
import subprocess
import sys
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock
from xml.etree import ElementTree

import pytest

from maxc_cli.exceptions import PermissionDeniedError, ValidationError
from maxc_cli.presentation.instance_timeline import build_baseline_dag_chart_spec
from maxc_cli.workflows import instance_trace as trace
from maxc_cli.workflows.instance_compare import compare_graphs
from maxc_cli.workflows.instance_graph import DAY, FlowGraph, TaskNode, simulate_net_saving_ms
from maxc_cli.workflows.instance_snapshot import snapshot

pytestmark = pytest.mark.unit


def cli(tmp_path, *args, code=0):
    env = {
        "HOME": str(tmp_path),
        "USERPROFILE": str(tmp_path),
        "PATH": os.environ["PATH"],
        "PYTHONIOENCODING": "utf-8",
        "PYTHONPATH": str(Path(__file__).resolve().parents[1] / "src"),
    }
    result = subprocess.run(
        [sys.executable, "-m", "maxc_cli", *args],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        encoding="utf-8",
        timeout=20,
    )
    assert result.returncode == code, (result.stdout, result.stderr)
    if code == 0:
        assert not result.stderr
    return json.loads(result.stdout) if "--json" in args else result.stdout


@pytest.mark.parametrize("cmd", ["trace", "compare"])
def test_command_contract(tmp_path, cmd):
    help_text = cli(tmp_path, "dataworks", "instance", cmd, "--help")
    assert "--from-job" in help_text and "--instance-id" in help_text
    name = "dataworks.instance." + cmd
    manifest = cli(tmp_path, "agent", "manifest", "--command", name, "--json")
    (entry,) = manifest["data"]["commands"]
    assert entry["command"] == name
    assert entry["network"] == ("conditional" if cmd == "compare" else "required")
    assert all(e["kind"] == "read" for e in entry["effects"] if e["scope"] == "remote")


SLA = {"state": "disabled", "breached": None, "overdue_sec": None}
DATE = int(datetime.fromisoformat("2026-06-15T00:00:00+08:00").timestamp() * 1000)


def diamond(current=True):
    graph = FlowGraph(103 if current else 203)
    base = 100 if current else 200
    day = DATE if current else DATE - DAY
    t = day + DAY + 5 * 3600000
    join = 1200 if current else 960
    for i, (start, end) in enumerate(
        (
            (0, 1200 if current else 600),
            (0, 960),
            (join, join + 60),
            (join + 60, join + (720 if current else 120)),
        ),
        1,
    ):
        graph.add_node(
            TaskNode(
                base + i,
                i,
                "ABCD"[i - 1],
                "ODPS_SQL",
                17,
                day,
                environment="Prod",
                status="Success",
                started_time_ms=t + start * 1000,
                finished_time_ms=t + end * 1000,
                trigger_time_ms=t,
                waiting_resource_time_ms=t + start * 1000,
            )
        )
    graph.add_edge(base + 1, base + 3)
    graph.add_edge(base + 2, base + 3)
    graph.add_edge(base + 3, base + 4)
    return graph


def compare(cur, ref):
    return compare_graphs(cur, ref, "explicit_dw_instance", SLA, [])[0]


def test_join_and_downstream_isolation():
    result = compare(diamond(), diamond(False))
    assert result["critical_paths"] == dict(current=["A", "C"], reference=["B", "C"])
    assert result["finish_drift_sec"] == 240 and result["critical_path_switched"]
    (item,) = result["candidates"]
    assert item["task_name"] == "A" and item["competing_task"] == "B"
    assert item["raw_saving_sec"] == 600
    assert item["terminal_net_saving_sec"] == result["combined_net_saving_sec"] == 240
    assert result["sla"]["breached"] is None


def test_two_joins_render_all_dependencies_without_inventing_a_chain():
    cur, ref = diamond(), diamond(False)
    for g in (cur, ref):
        base = g.anchor_instance_id - 3
        g.anchor_instance_id = base + 4
        root = g.nodes[base + 1]
        for k in range(5, 9):
            node = replace(
                root,
                instance_id=base + k,
                task_id=k,
                task_name="root_" + str(k),
                finished_time_ms=root.started_time_ms + 10000 * k,
            )
            g.add_node(node)
            g.add_edge(base + k, base + 4)
        g.add_edge(base + 5, base + 3)
    result, layout = compare_graphs(cur, ref, "explicit_dw_instance", SLA, [])
    assert result["outcome"] == "dag"
    spec = build_baseline_dag_chart_spec(**layout)
    for graph, band in zip((ref, cur), spec["bands"]):
        role = band["role"]
        edges = {(e["from"], e["to"]) for e in band["edges"]}
        assert edges == {
            (f"{role}_{a}", f"{role}_{b}") for a in graph.nodes for b in graph.children[a]
        }
        for lane in band["lanes"]:
            for a, b in zip(lane["items"], lane["items"][1:]):
                assert a["end_sec"] <= b["start_sec"]


@pytest.mark.parametrize(
    ("queue_ms", "expected"),
    [
        (0, "调度间隔 60s"),
        (2000, "调度间隔 58s · 排队 2s"),
        (60000, "资源排队 60s"),
        (None, "启动前等待 60s"),
    ],
)
def test_svg_distinguishes_dispatch_from_resource_wait(queue_ms, expected):
    cur, ref = diamond(), diamond(False)
    node = ref.nodes[201]
    node.trigger_time_ms = node.started_time_ms - 60000
    node.waiting_resource_time_ms = node.started_time_ms - queue_ms if queue_ms is not None else None
    _, layout = compare_graphs(cur, ref, "explicit_dw_instance", SLA, [])
    spec = build_baseline_dag_chart_spec(**layout)
    item = next(
        item for lane in spec["bands"][0]["lanes"] for item in lane["items"]
        if item["id"] == "reference_201"
    )
    assert item["wait_label"] == expected
    assert item["start_sec"] - item["wait_start_sec"] == 60


def test_trigger_gate_caps_saving_and_two_drivers_are_preserved():
    cur, ref = diamond(), diamond(False)
    cur.nodes[103].trigger_time_ms = cur.nodes[103].started_time_ms - 30000
    ref.nodes[203].trigger_time_ms = cur.nodes[103].trigger_time_ms - DAY
    ref.nodes[203].started_time_ms = ref.nodes[203].waiting_resource_time_ms = ref.nodes[
        203
    ].trigger_time_ms
    ref.nodes[203].finished_time_ms = ref.nodes[203].started_time_ms + 60000
    assert compare(cur, ref)["combined_net_saving_sec"] == 30
    cur = diamond()
    cur.nodes[102].finished_time_ms = cur.nodes[101].finished_time_ms
    data = compare(cur, ref)
    assert data["critical_drivers"]["current"]["103"] == ["101", "102"]
    assert all(x["terminal_net_saving_sec"] == 0 for x in data["candidates"])
    assert data["combined_net_saving_sec"] == 240


def test_backfill_replay_never_moves_submission_to_the_historical_trigger():
    cur, ref = diamond(), diamond(False)
    for graph in (cur, ref):
        for node in graph.nodes.values():
            node.workflow_instance_type = "SupplementData"
            node.waiting_trigger_time_ms = node.started_time_ms
            node.trigger_time_ms -= 3 * DAY
    assert simulate_net_saving_ms(cur, [101, 102, 103], 103, {}) == (0, None)
    data = compare(cur, ref)
    assert data["finish_drift_sec"] is None
    assert data["flow_span_drift_sec"] == data["combined_net_saving_sec"] == 240
    assert data["candidates"][0]["raw_saving_sec"] == 600


def test_normal_root_gate_can_move_when_reference_trigger_is_earlier():
    cur, ref = diamond(), diamond(False)
    cur.nodes[101].trigger_time_ms += 600000
    cur.nodes[101].started_time_ms += 600000
    cur.nodes[101].waiting_resource_time_ms += 600000
    data = compare(cur, ref)
    assert data["candidates"][0]["trigger_shift_saving_sec"] == 600
    assert data["combined_net_saving_sec"] == 240


def test_shifted_gate_only_recovers_time_after_the_last_parent():
    cur, ref = diamond(), diamond(False)
    cur.nodes[101].finished_time_ms -= 600000
    cur.nodes[103].trigger_time_ms = cur.nodes[103].started_time_ms
    data = compare(cur, ref)
    (candidate,) = data["candidates"]
    assert candidate["task_name"] == "C"
    assert candidate["trigger_shift_saving_sec"] == 240
    assert candidate["raw_saving_sec"] == data["combined_net_saving_sec"] == 240


@pytest.mark.parametrize(
    "failure",
    [
        "ambiguous_alignment",
        "reference_unfinished",
        "partial_graph",
        "scope_mismatch",
        "topology_changed",
        "cyclic_dependencies",
        "non_executing_cycle",
    ],
)
def test_inconclusive_never_invents_savings(failure):
    cur, ref = diamond(), diamond(False)
    if failure == "ambiguous_alignment":
        for n in ref.nodes.values():
            n.task_id = -1
    if failure == "reference_unfinished":
        ref.nodes[203].status = "Running"
        ref.nodes[203].finished_time_ms = None
    if failure == "partial_graph":
        cur.hit_node_cap = True
    if failure == "scope_mismatch":
        cur.nodes[103].environment = "Dev"
    if failure == "topology_changed":
        cur.add_edge(101, 102)
    if failure == "cyclic_dependencies":
        cur.add_edge(103, 101)
    if failure == "non_executing_cycle":
        ref.nodes[201].recurrence = "RealtimeDeprecated"
    data = compare(cur, ref)
    assert data["reason"] == failure and data["outcome"] == "inconclusive"
    assert not data["candidates"] and data["combined_net_saving_sec"] is None


def test_offline_subprocess_and_no_overwrite(tmp_path):
    for name, graph in [("now", diamond()), ("then", diamond(False))]:
        graph.nodes[graph.anchor_instance_id].task_name = "<demo>&"
        (tmp_path / name).write_text(
            json.dumps(
                dict(
                    command="dataworks instance trace",
                    status="success",
                    version="2.0",
                    data=snapshot(graph, SLA),
                    metadata={"region": "cn-shanghai"},
                )
            )
        )
    args = [
        "dataworks",
        "instance",
        "compare",
        "--current-file",
        "now",
        "--reference-file",
        "then",
        "--report-dir",
        "report",
        "--json",
    ]
    result = cli(tmp_path, *args)
    assert not result["metadata"]["network_used"]
    assert result["data"]["combined_net_saving_sec"] == 240
    assert result == json.loads((tmp_path / "report/comparison.json").read_text(encoding="utf-8"))
    tree = ElementTree.parse(tmp_path / "report/timeline.svg")
    assert tree.getroot().attrib["role"] == "img" and "<demo>" in "".join(tree.getroot().itertext())
    report = (tmp_path / "report/report.md").read_text(encoding="utf-8")
    assert "关键路径" in report and "## 节点组合试算" in report
    assert report.index("智能基线已停用") < report.index("各节点耗时")
    assert "<demo>" not in report and "&lt;demo&gt;" in report
    assert not any(line.startswith("    ") for line in report.splitlines())
    assert result["data"]["minimal_task_ids"] == ["1"]
    assert [r["net_saving_sec"] for r in result["data"]["scenarios"]] == [0, 240]
    assert all(r["margin_sec"] is None for r in result["data"]["scenarios"])
    assert cli(tmp_path, *args, code=1)["status"] == "failure"
    (tmp_path / "now").write_text('{"status": "success"}')
    assert cli(tmp_path, *args[:-3], "--json", code=1)["error"]["code"] == "VALIDATION_ERROR"


def test_source_and_log_allowlist():
    raw = b'<Job><Query>SKYNET_TASKID=8</Query><Config><Property><Name>settings</Name><Value>{"SKYNET_TASKID":"7"}</Value></Property></Config></Job>'
    assert trace._source_anchor(raw) == {"SKYNET_TASKID": "7"}
    with pytest.raises(ValidationError):
        trace._source_anchor(raw.replace(b"</Job>", b"<SKYNET_TASKID>42</SKYNET_TASKID></Job>"))
    assert trace._linked_job("https://x.invalid/?p=a&i=b") == (None, None)
    assert trace._linked_job("https://logview.aliyun.com/?p=upstream&i=one&token=secret") == (
        "upstream",
        "one",
    )


def test_signed_reads_and_scoped_permission_failures(tmp_path, monkeypatch):
    monkeypatch.setattr(trace.time, "sleep", lambda _: None)
    monkeypatch.setattr(
        trace,
        "resolve_auth_connection",
        lambda *a, **k: SimpleNamespace(region_name="cn-shanghai", openapi_account=Mock()),
    )
    app = SimpleNamespace(config=SimpleNamespace(mode="public"), _lazy_cache=None, cwd=tmp_path)
    command = "dataworks.instance.compare"
    calls = []

    def req(api, action, path, **kw):
        calls.append(action)
        assert not kw["write"]
        if action == "GetBaseline":
            assert api.version == "2020-05-18"
            raise PermissionDeniedError(
                "denied", context={"requestId": "r1", "action": action, "sourceCode": "Forbidden"}
            )
        assert api.version == "2024-05-18"
        if action == "GetTaskInstance":
            iid = kw["query"]["Id"]
            if iid == 600:
                raise PermissionDeniedError("denied", context={"requestId": "r2"})
            t = DATE + (DAY if iid == 100 else 0)
            return {
                "TaskInstance": {
                    "Id": iid,
                    "TaskId": 42,
                    "TaskName": "job",
                    "TaskType": "ODPS_SQL",
                    "TriggerTime": t,
                    "StartedTime": t + 2000,
                    "FinishedTime": t + 4000,
                    "WaitingResourceTime": t + 1000,
                    "Bizdate": t - DAY,
                    "ProjectId": 17,
                    "ProjectEnv": "Prod",
                    "Status": "Success",
                    "BaselineId": 5,
                    "PeriodNumber": 1,
                    "RunNumber": 1,
                    "WorkflowInstanceType": "Normal",
                    "Script": {"Content": "must-not-leak"},
                }
            }
        assert action in {"ListUpstreamTaskInstances", "ListDownstreamTaskInstances"}
        return {"PagingInfo": {"TotalCount": 0, "TaskInstances": []}}

    monkeypatch.setattr(trace.DataWorksOpenAPI, "request", req)
    env, _ = trace.timeline(app, command, instance_id=100, reference_id=200)
    assert env.data["outcome"] == "single_node" and env.data["finish_drift_sec"] == 0
    assert env.data["sla"]["state"] == "unavailable"
    assert env.metadata["partial_errors"][0]["requestId"] == "r1"
    assert "must-not-leak" not in json.dumps(env.to_dict())
    with pytest.raises(PermissionDeniedError) as e:
        trace.timeline(app, command, instance_id=600)
    assert e.value.context["action"] == "GetTaskInstance" and e.value.context["requestId"] == "r2"
    assert calls.count("GetTaskInstance") == 3


def observe_sla(node, **overrides):
    node.baseline_id = 55
    config = dict(
        BaselineId=55,
        ProjectId=17,
        Enabled=True,
        NodeIds=[3],
        BaselineType="DAILY",
        OverTimeSettings=[{"Cycle": 1, "Time": "09:30"}],
    )
    cycle = dict(
        BaselineId=55,
        ProjectId=17,
        Bizdate=DATE,
        InGroupId=1,
        Status="SAFE",
        FinishStatus="FINISH",
        FinishTime=node.finished_time_ms,
        SlaTime=node.finished_time_ms + 60000,
        LastInstance=dict(InstanceId=103, NodeId=3, Owner="never export"),
    )
    cycle.update(overrides)
    reader = object.__new__(trace.Reader)
    reader.warnings = []
    reader.partial = []
    reader.optional = Mock(side_effect=[{"Data": config}, {"Data": cycle}])
    result = reader.sla(node)
    assert reader.optional.call_args.args == ("GetBaselineStatus",)
    assert reader.optional.call_args.kwargs == dict(
        BaselineId=55, Bizdate="2026-06-15T00:00:00+0800", InGroupId=1
    )
    return result


@pytest.mark.parametrize("status,delta", [("SAFE", -60), ("OVER", 75)])
def test_actual_sla_survives_offline_replay(tmp_path, status, delta):
    g = diamond()
    node = g.nodes[103]
    sla = observe_sla(node, Status=status, SlaTime=node.finished_time_ms - delta * 1000)
    assert sla["state"] == "verified" and sla["breached"] is (delta > 0)
    assert sla["overdue_sec"] == max(delta, 0)
    assert sla["margin_sec"] == -delta
    assert "never export" not in str(sla)
    assert sla["configured_time"] == "09:30"
    for name, graph, info in [("now", g, sla), ("ref", diamond(False), SLA)]:
        (tmp_path / name).write_text(
            json.dumps(
                dict(
                    command="dataworks instance trace",
                    status="success",
                    version="2.0",
                    data=snapshot(graph, info),
                    metadata={"region": "cn-shanghai"},
                )
            )
        )
    args = ["dataworks", "instance", "compare", "--current-file", "now", "--reference-file", "ref"]
    result = cli(tmp_path, *args, "--report-dir", "evidence", "--json")
    assert result["data"]["sla"] == sla and not result["metadata"]["network_used"]
    assert ("已破线" if delta > 0 else "按时完成") in (tmp_path / "evidence/report.md").read_text(encoding="utf-8")
    assert "当期承诺" in (tmp_path / "evidence/timeline.svg").read_text(encoding="utf-8")
    d = json.loads((tmp_path / "now").read_text(encoding="utf-8"))
    d["data"]["sla"]["evidence"]["dw_instance_id"] = "777"
    (tmp_path / "now").write_text(json.dumps(d))
    assert cli(tmp_path, *args, "--json", code=1)["error"]["code"] == "VALIDATION_ERROR"


@pytest.mark.parametrize(
    "override",
    [
        {"Bizdate": DATE - DAY},
        {"ProjectId": 333},
        {"BaselineId": 777},
        {"InGroupId": 2},
        {"LastInstance": {"InstanceId": 305, "NodeId": 3}},
        {"Status": "DANGROUS"},
        {"Status": "ERROR"},
        {"Status": "OVER"},
        {"SlaTime": None},
    ],
)
def test_sla_requires_matching_completed_baseline_instance(override):
    sla = observe_sla(diamond().nodes[103], **override)
    assert sla["state"] == "current_config"
    assert sla["breached"] is None and sla["overdue_sec"] is None


@pytest.mark.parametrize("status", ["SAFE", "OVER"])
def test_baseline_lags_successful_sql(status):
    sla = observe_sla(diamond().nodes[103], Status=status, FinishStatus="UNFINISH", FinishTime=None)
    assert sla["state"] == "pending"
    assert sla["breached"] is None and sla["overdue_sec"] is None


def short_run(current, late):
    g = diamond(current)
    anchor = g.anchor_instance_id
    t = g.nodes[anchor].bizdate_ms + DAY + 480000
    # Each tuple is the scheduled minute, dispatch, queue, execution.
    if current:
        rows = [(0, 1, 5, 5), (0, 2, 7, 3), (4, 2, 6, 10) if late else (0, 1, 4, 7)]
    else:
        rows = [(0, 2, 1, 6), (0, 1, 2, 5), (5, 1, 3, 7) if late else (1, 1, 3, 5)]
    for i, (minute, dispatch, queue, execution) in enumerate(rows, anchor - 2):
        node = g.nodes[i]
        node.trigger_time_ms = t + minute * 60000
        ready = max([node.trigger_time_ms] + [g.nodes[p].finished_time_ms for p in g.parents[i]])
        node.waiting_resource_time_ms = ready + dispatch * 1000
        node.started_time_ms = node.waiting_resource_time_ms + queue * 1000
        node.finished_time_ms = node.started_time_ms + execution * 1000
    return g


@pytest.mark.parametrize("late", [False, True])
def test_minimal_replay_separates_gate_from_upstream(late):
    cur, ref = short_run(True, late), short_run(False, late)
    sla = observe_sla(
        cur.nodes[103],
        Status="OVER" if late else "SAFE",
        SlaTime=DATE + DAY + (10 if late else 20) * 60000,
    )
    data = compare_graphs(cur, ref, "explicit_files", sla, [])[0]
    a, b, c = data["stages"]
    assert (
        a["upstream_wait_sec"]
        == b["upstream_wait_sec"]
        == dict(reference=None, current=None, delta=None)
    )
    assert c["upstream_wait_sec"] == (
        dict(reference=0, current=0, delta=0) if late else dict(reference=0, current=12, delta=12)
    )
    assert c["trigger_gate_sec"]["current"] == (228 if late else 0)
    target = next(x for x in data["candidates"] if x["task_id"] == "3")
    assert target["wait_saving_sec"] == (4 if late else 1)
    assert target["exec_saving_sec"] == (3 if late else 2)
    assert data["combined_net_saving_sec"] == 7
    assert data["minimal_task_ids"] == (["3"] if late else ["1", "2", "3"])
    scenarios = data["scenarios"]
    assert len(scenarios) == 8
    assert [x["net_saving_sec"] for x in scenarios] == (
        [0, 0, 0, 7, 0, 7, 7, 7] if late else [0, 0, 1, 3, 4, 3, 4, 7]
    )
    assert scenarios[-1]["margin_sec"] == (-131 if late else 703)
    assert scenarios[0]["finished_at"] == data["current"]["finished_at"]
    moves = {
        x["trigger_at"][11:16]: (x["finished_at"][11:19], x["margin_sec"])
        for x in data["schedule_scenarios"]
    }
    if late:
        assert moves["00:08"] == ("00:08:30", 90)
        assert moves["00:09"] == ("00:09:18", 42)
        assert moves["00:10"] == ("00:10:18", -18)
        assert moves["00:12"] == ("00:12:18", -138)
    else:
        assert not moves


@pytest.mark.parametrize("issue", ["pending", "denied", "different_finish", "other_workflow"])
def test_no_schedule_claim_without_matching_baseline_and_daily_graph(issue):
    cur, ref = short_run(True, True), short_run(False, True)
    sla = observe_sla(cur.nodes[103], Status="OVER", SlaTime=DATE + DAY + 600000)
    if issue in ("pending", "denied"):
        sla = {"state": issue}
    if issue == "different_finish":
        sla["evidence"]["finished_at"] = "2026-06-16T00:12:19+08:00"
    if issue == "other_workflow":
        cur.nodes[101].workflow_instance_type = ref.nodes[201].workflow_instance_type = (
            "SupplementData"
        )
    data = compare_graphs(cur, ref, "explicit_files", sla, [])[0]
    assert not data["schedule_scenarios"]
    if issue != "other_workflow":
        assert data["scenarios"] and all(x["margin_sec"] is None for x in data["scenarios"])
