"""Allowlisted, versioned snapshot format for offline instance comparison."""

from __future__ import annotations

import datetime as dt
import json
import os
import re
import stat
from pathlib import Path

from ..exceptions import ValidationError
from ..state.permissions import _is_link_or_reparse
from .dataworks import _bizdate
from .instance_graph import (
    FlowGraph,
    TaskNode,
    _flow_origin_ms,
    _topological_order,
    format_bizdate_ms,
    metrics,
    reachable,
    timestamp,
)

SCHEMA = "dataworks.instance.trace.v1"
TIMES = {
    "trigger_at": "trigger_time_ms",
    "waiting_trigger_at": "waiting_trigger_time_ms",
    "waiting_resource_at": "waiting_resource_time_ms",
    "started_at": "started_time_ms",
    "finished_at": "finished_time_ms",
}


def target(graph):
    node = graph.nodes[graph.anchor_instance_id]
    origin = _flow_origin_ms(graph, 0)
    end = node.finished_time_ms
    return dict(
        dw_instance_id=str(node.instance_id),
        task_id=str(node.task_id),
        task_name=node.task_name,
        task_type=node.task_type,
        status=node.status,
        project=node.mc_project,
        instance_id=node.mc_instance,
        biz_date=format_bizdate_ms(node.bizdate_ms),
        trigger_at=timestamp(node.trigger_time_ms),
        finished_at=timestamp(end),
        flow_span_sec=(end - origin) / 1000 if origin and end and end >= origin else None,
    )


def coverage(graph):
    return dict(
        truncated=bool(
            graph.hit_node_cap
            or graph.hit_depth_cap
            or graph.truncated_self_dep_count
            or graph.pruned_branch_count
            or graph.incomplete
        ),
        virtual_roots_excluded=graph.virtual_root_count,
        slack_pruned=graph.pruned_branch_count,
        hit_node_cap=graph.hit_node_cap,
        hit_depth_cap=graph.hit_depth_cap,
        self_dependencies_excluded=graph.truncated_self_dep_count,
        business_upstream_count=len(reachable(graph, graph.parents)) - 1,
        business_downstream_count=len(reachable(graph, graph.children)) - 1,
        cyclic=not bool(_topological_order(graph)),
    )


def snapshot(graph, sla):
    anchor = graph.nodes[graph.anchor_instance_id]
    nodes = []
    for i, n in sorted(graph.nodes.items()):
        nodes.append(
            dict(
                dw_instance_id=str(i),
                task_id=str(n.task_id),
                workspace_id=str(n.project_id),
                task_name=n.task_name,
                task_type=n.task_type,
                environment=n.environment,
                workflow_type=n.workflow_instance_type,
                recurrence=n.recurrence,
                status=n.status,
                period_number=n.period_number,
                run_number=n.run_number,
                pruned=n.pruned_by_slack,
                biz_date=format_bizdate_ms(n.bizdate_ms),
                project=n.mc_project,
                instance_id=n.mc_instance,
                **{key: timestamp(getattr(n, field)) for key, field in TIMES.items()},
                **metrics(graph, n),
            )
        )
    return dict(
        schema=SCHEMA,
        scope="single_node" if len(nodes) == 1 else "dag",
        target=target(graph),
        workspace_id=str(anchor.project_id),
        environment=anchor.environment,
        workflow_type=anchor.workflow_instance_type,
        nodes=nodes,
        edges=[[str(a), str(b)] for a in sorted(graph.nodes) for b in sorted(graph.children[a])],
        coverage=coverage(graph),
        sla=sla,
    )


def _path(base, value):
    path = (Path(base) / Path(value).expanduser()).absolute()
    try:
        if any(_is_link_or_reparse(p.lstat()) for p in path.parents if p != Path("/")):
            raise ValidationError("Linked parent directories are not supported.")
    except OSError as exc:
        raise ValidationError("Cannot access parent directory.") from exc
    return path


def validate_destination(base, value):
    path = _path(base, value)
    if os.path.lexists(path) or not path.parent.is_dir():
        raise ValidationError("Choose a new report directory in an existing directory.")
    return path


def _time(value):
    if value is None:
        return None
    d = dt.datetime.fromisoformat(value)
    if d.utcoffset() != dt.timedelta(hours=8):
        raise ValueError
    ms = round(d.timestamp() * 1000)
    if not 0 < ms < 253402214400000:
        raise ValueError
    return ms


def _id(value):
    if not re.fullmatch(r"[1-9]\d{0,17}", value):
        raise ValueError
    return int(value)


def _text(value):
    if (
        not isinstance(value, str)
        or len(value) > 256
        or re.search(r"[\x00-\x1f\x7f-\x9f\ud800-\udfff]", value)
    ):
        raise ValueError
    return value


def resolve_cycle_sla(node, info, evidence):
    """Bind the baseline observation to this exact scheduled output, including offline."""
    identity = dict(
        baseline_id=info["baseline_id"],
        workspace_id=str(node.project_id),
        biz_date=format_bizdate_ms(node.bizdate_ms),
        period_number=node.period_number,
        task_id=str(node.task_id),
        dw_instance_id=str(node.instance_id),
    )
    if (
        not isinstance(evidence, dict)
        or node.workflow_instance_type != "Normal"
        or node.environment != "Prod"
        or node.status != "Success"
        or not node.finished_time_ms
        or node.recurrence in {"RealtimeDeprecated", "Skip", "Empty"}
        or node.period_number <= 0
        or node.task_id <= 0
        or any(evidence.get(k) != v for k, v in identity.items())
    ):
        return None
    # DataWorks may already predict OVER before the scheduled SQL starts, or
    # keep it UNFINISH for a while after the SQL has succeeded.
    if evidence.get("finish_status") == "UNFINISH":
        return dict(info, state="pending")
    if evidence.get("finish_status") != "FINISH" or evidence.get("status") not in ("SAFE", "OVER"):
        return None
    committed, end = _time(evidence.get("committed_at")), _time(evidence.get("finished_at"))
    if not committed or not end:
        return None
    margin = (committed - end) / 1000
    breached = evidence["status"] == "OVER"
    if breached != (margin < 0):
        return None
    return dict(
        info,
        state="verified",
        breached=breached,
        overdue_sec=max(0, -margin),
        margin_sec=margin,
        evidence=dict(
            identity,
            status=evidence["status"],
            finish_status="FINISH",
            committed_at=timestamp(committed),
            finished_at=timestamp(end),
        ),
    )


def load_snapshot(base, value):
    path = _path(base, value)
    try:
        st = path.lstat()
        if _is_link_or_reparse(st) or not stat.S_ISREG(st.st_mode) or st.st_size > 8 * 1024**2:
            raise ValueError
        with path.open("rb") as f:
            if not os.path.samestat(st, os.fstat(f.fileno())):
                raise ValueError
            doc = json.loads(f.read(8 * 1024**2 + 1))
        data = doc["data"]
        if (
            doc["command"] != "dataworks instance trace"
            or doc["status"] != "success"
            or doc["version"] != "2.0"
            or data["schema"] != SCHEMA
            or not 1 <= len(data["nodes"]) <= 250
            or len(data["edges"]) > 62500
        ):
            raise ValueError
        g = FlowGraph(_id(data["target"]["dw_instance_id"]))
        for row in data["nodes"]:
            iid = _id(row["dw_instance_id"])
            if iid in g.nodes or any(
                type(row[k]) is not int or row[k] < 0 for k in ("period_number", "run_number")
            ):
                raise ValueError
            node = TaskNode(
                iid,
                -1 if row["task_id"] == "-1" else _id(row["task_id"]),
                _text(row["task_name"]),
                _text(row["task_type"]),
                _id(row["workspace_id"]),
                _bizdate(row["biz_date"]),
                environment=_text(row["environment"]),
                workflow_instance_type=_text(row["workflow_type"]),
                recurrence=_text(row.get("recurrence", "")),
                status=_text(row["status"]),
                run_number=row["run_number"],
                period_number=row["period_number"],
                pruned_by_slack=row.get("pruned") is True,
                mc_instance=_text(row["instance_id"]) if row.get("instance_id") else None,
                mc_project=_text(row["project"]) if row.get("project") else None,
                **{v: _time(row.get(k)) for k, v in TIMES.items()},
            )
            if node.bizdate_ms <= 0 or (
                node.started_time_ms
                and node.finished_time_ms
                and node.finished_time_ms < node.started_time_ms
            ):
                raise ValueError
            g.add_node(node)
        for pair in data["edges"]:
            if not isinstance(pair, list) or len(pair) != 2:
                raise ValueError
            a, b = map(_id, pair)
            if a not in g.nodes or b not in g.nodes or b in g.children[a]:
                raise ValueError
            g.add_edge(a, b)
        a = g.nodes[g.anchor_instance_id]
        if (
            str(a.project_id) != data["workspace_id"]
            or a.environment != data["environment"]
            or a.workflow_instance_type != data["workflow_type"]
            or reachable(g, g.parents) | reachable(g, g.children) != set(g.nodes)
        ):
            raise ValueError
        c = data["coverage"]
        if (
            c["business_upstream_count"] != len(reachable(g, g.parents)) - 1
            or c["business_downstream_count"] != len(reachable(g, g.children)) - 1
            or data["target"]["task_id"] != str(a.task_id)
            or data["target"]["biz_date"] != format_bizdate_ms(a.bizdate_ms)
        ):
            raise ValueError
        g.incomplete = c["truncated"] is not False
        g.hit_node_cap = c.get("hit_node_cap") is True
        g.hit_depth_cap = c.get("hit_depth_cap") is True
        g.pruned_branch_count = sum(int(n.pruned_by_slack) for n in g.nodes.values())
        g.virtual_root_count = int(c.get("virtual_roots_excluded", 0))
        g.truncated_self_dep_count = int(c.get("self_dependencies_excluded", 0))
        sla = data["sla"]
        result = dict(state=_text(sla["state"]), breached=None, overdue_sec=None)
        if sla.get("baseline_id"):
            result["baseline_id"] = str(_id(sla["baseline_id"]))
        result["configured_time"] = None
        if sla.get("configured_time"):
            if not re.fullmatch(r"(?:[0-3]?[0-9]|4[0-7]):[0-5][0-9]", sla["configured_time"]):
                raise ValueError
            result["configured_time"] = _text(sla["configured_time"])
        if result["state"] == "verified":
            result = resolve_cycle_sla(a, result, sla["evidence"])
            if result is None or result["state"] != "verified":
                raise ValueError
        return g, result, _text(doc["metadata"]["region"])
    except (
        OSError,
        ValueError,
        KeyError,
        TypeError,
        OverflowError,
        RecursionError,
        AttributeError,
    ) as exc:
        raise ValidationError(
            "Invalid or unsupported DataWorks trace snapshot. Use trace --json."
        ) from exc
