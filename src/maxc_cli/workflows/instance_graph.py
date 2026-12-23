"""Per-cycle dependency graph and forward scheduling model, adapted from the OpenClaw baseline engine."""

from __future__ import annotations

import datetime as dt
from collections import deque
from dataclasses import dataclass, field
from typing import Any

SHANGHAI_TZ = dt.timezone(dt.timedelta(hours=8))
DAY = 86_400_000
CycleKey = tuple[int, str, int, int, int]


def timestamp(ms):
    return dt.datetime.fromtimestamp(ms / 1000, SHANGHAI_TZ).isoformat() if ms else None


def format_bizdate_ms(ms):
    return timestamp(ms)[:10]


@dataclass
class TaskNode:
    instance_id: int
    task_id: int
    task_name: str
    task_type: str
    project_id: int
    bizdate_ms: int
    period_number: int = 1
    run_number: int = 1
    status: str = ""
    trigger_time_ms: int | None = None
    waiting_trigger_time_ms: int | None = None
    waiting_resource_time_ms: int | None = None
    started_time_ms: int | None = None
    finished_time_ms: int | None = None
    baseline_id: int | None = None
    workflow_instance_type: str = "Normal"
    environment: str = ""
    recurrence: str = ""
    mc_project: str | None = None
    mc_instance: str | None = None
    description: str = ""
    pruned_by_slack: bool = False

    def cycle_align_key(self, anchor_bizdate_ms: int) -> CycleKey:
        biz_offset_ms = (
            anchor_bizdate_ms - self.bizdate_ms
            if (anchor_bizdate_ms > 0 and self.bizdate_ms > 0)
            else 0
        )
        return (self.project_id, self.environment, self.task_id, self.period_number, biz_offset_ms)

    @property
    def exec_duration_ms(self) -> int:
        if self.started_time_ms and self.finished_time_ms:
            return max(0, self.finished_time_ms - self.started_time_ms)
        return 0

    @property
    def resource_queue_ms(self) -> int:
        if (
            self.started_time_ms
            and self.waiting_resource_time_ms
            and self.waiting_resource_time_ms > 0
        ):
            return max(0, self.started_time_ms - self.waiting_resource_time_ms)
        return 0

    @property
    def is_virtual_root(self) -> bool:
        if self.task_type.upper() != "VIRTUAL":
            return False
        lower_name = self.task_name.lower()
        lower_desc = self.description.lower()
        return lower_name.endswith("_root") or "default root node" in lower_desc


@dataclass
class FlowGraph:
    anchor_instance_id: int
    nodes: dict[int, TaskNode] = field(default_factory=dict)
    # parent_id -> set of child_ids
    children: dict[int, set[int]] = field(default_factory=dict)
    # child_id -> set of parent_ids
    parents: dict[int, set[int]] = field(default_factory=dict)
    pruned_branch_count: int = 0
    truncated_self_dep_count: int = 0
    virtual_root_count: int = 0
    hit_node_cap: bool = False
    hit_depth_cap: bool = False
    incomplete: bool = False

    def add_node(self, node: TaskNode) -> None:
        self.nodes[node.instance_id] = node
        self.children.setdefault(node.instance_id, set())
        self.parents.setdefault(node.instance_id, set())

    def add_edge(self, parent_id: int, child_id: int) -> None:
        self.children.setdefault(parent_id, set()).add(child_id)
        self.parents.setdefault(child_id, set()).add(parent_id)


def _compute_depths(graph: FlowGraph, topo_order: list[int]) -> dict[int, int]:
    depths: dict[int, int] = {}
    for nid in topo_order:
        preds = [depths[p] for p in graph.parents.get(nid, ()) if p in depths]
        depths[nid] = (max(preds) + 1) if preds else 1
    return depths


def decompose_node_schedule_wait(
    node: TaskNode,
    parent_nodes: list[TaskNode],
) -> dict[str, Any]:
    """Deterministically split scheduling latency into 4 DataWorks wait components."""
    max_parent_finish = max(
        (p.finished_time_ms for p in parent_nodes if p.finished_time_ms),
        default=None,
    )
    started = node.started_time_ms or 0
    trigger_ts = node.trigger_time_ms or 0
    wait_trigger_ts = node.waiting_trigger_time_ms or 0
    wait_res_ts = node.waiting_resource_time_ms or 0

    resource_queue_ms = node.resource_queue_ms
    gate_end_ts = wait_res_ts if (wait_res_ts and wait_res_ts <= started) else started

    trigger_gate_wait_ms = 0
    if max_parent_finish is not None:
        if trigger_ts > 0 and trigger_ts > max_parent_finish:
            effective_gate_end = min(gate_end_ts, trigger_ts) if gate_end_ts > 0 else trigger_ts
            trigger_gate_wait_ms = max(0, effective_gate_end - max_parent_finish)
        ready_floor = max(max_parent_finish, trigger_ts)
    elif node.workflow_instance_type != "Normal":
        # SupplementData / ManualWorkflow root nodes carry historical Bizdate TriggerTime
        # (often hours/days before submission); use WaitingTriggerTime / WaitingResourceTime
        # as the real entry floor while still capturing future TriggerTime gate waits.
        if wait_trigger_ts > 0 and (not started or wait_trigger_ts <= started):
            effective_entry = wait_trigger_ts
        elif wait_res_ts > 0 and (not started or wait_res_ts <= started):
            effective_entry = wait_res_ts
        else:
            effective_entry = started
        if trigger_ts > 0 and effective_entry > 0 and trigger_ts > effective_entry:
            effective_gate_end = min(gate_end_ts, trigger_ts) if gate_end_ts > 0 else trigger_ts
            trigger_gate_wait_ms = max(0, effective_gate_end - effective_entry)
            ready_floor = trigger_ts
        else:
            ready_floor = effective_entry
    else:
        ready_floor = trigger_ts or wait_trigger_ts or started

    post_trigger_wait_ms = max(0, started - ready_floor) if (started and ready_floor) else 0
    residual_dispatch_or_rerun_ms = max(0, post_trigger_wait_ms - resource_queue_ms)
    total_self_wait_ms = trigger_gate_wait_ms + post_trigger_wait_ms
    if max_parent_finish and started:
        total_after_parent_ms = max(0, started - max_parent_finish)
    else:
        total_after_parent_ms = total_self_wait_ms

    return {
        "max_parent_finish_ms": max_parent_finish,
        "trigger_gate_wait_ms": trigger_gate_wait_ms,
        "resource_group_queue_ms": resource_queue_ms,
        "dispatch_or_rerun_gap_ms": residual_dispatch_or_rerun_ms,
        "post_trigger_wait_ms": post_trigger_wait_ms,
        "self_wait_after_ready_ms": total_self_wait_ms,
        "wait_after_parent_finish_ms": total_after_parent_ms,
        "run_number": node.run_number,
        "rerun_count": max(0, node.run_number - 1),
    }


def simulate_net_saving_ms(
    graph: FlowGraph,
    topo_order: list[int],
    target_id: int,
    restored_durations_ms: dict[int, tuple[int, int, int]],
) -> tuple[int, str | None]:
    net, competing, _ = simulate_scenario_ms(graph, topo_order, target_id, restored_durations_ms)
    return net, competing


def simulate_scenario_ms(
    graph: FlowGraph,
    topo_order: list[int],
    target_id: int,
    restored_durations_ms: dict[int, tuple[int, int, int]],
) -> tuple[int, str | None, int | None]:
    """Restore selected (post-trigger wait, execution, trigger time) and replay joins."""
    target_node = graph.nodes[target_id]
    sim_finish: dict[int, int] = {}
    competing_task: str | None = None

    for nid in topo_order:
        node = graph.nodes[nid]
        preds = sorted(p for p in graph.parents.get(nid, ()) if p in sim_finish)
        orig_parent_nodes = [
            graph.nodes[p]
            for p in graph.parents.get(nid, ())
            if p in graph.nodes and graph.nodes[p].finished_time_ms
        ]
        orig_wait_info = decompose_node_schedule_wait(node, orig_parent_nodes)
        orig_parent_max = orig_wait_info["max_parent_finish_ms"]
        orig_post_wait = orig_wait_info["post_trigger_wait_ms"]
        orig_exec = node.exec_duration_ms

        new_wait, new_exec, trigger = restored_durations_ms.get(
            nid, (orig_post_wait, orig_exec, node.trigger_time_ms or 0)
        )

        if preds:
            sim_parent_max = max(sim_finish[p] for p in preds)
            sim_start = max(sim_parent_max, trigger) + new_wait
            # Check if a competing parallel branch became the new bottleneck at a join gate.
            if orig_parent_max and len(preds) >= 2:
                orig_driver = max(
                    preds,
                    key=lambda p: graph.nodes[p].finished_time_ms or 0,
                )
                new_driver = max(preds, key=lambda p: sim_finish[p])
                if (
                    new_driver != orig_driver
                    and competing_task is None
                    and sim_parent_max >= trigger
                ):
                    competing_task = graph.nodes[new_driver].task_name
        else:
            base_anchor = node.started_time_ms or (node.finished_time_ms or 0)
            orig_root_ready = base_anchor - orig_post_wait
            # A backfill carries the historical scheduled time, often days before
            # submission. Preserve the observed entry unless we explicitly move
            # a normal cycle's gate. An unchanged replay must reproduce the run.
            if (
                node.workflow_instance_type == "Normal"
                and trigger
                and trigger != node.trigger_time_ms
            ):
                orig_root_ready = min(orig_root_ready, trigger)
            sim_start = orig_root_ready + new_wait

        sim_finish[nid] = sim_start + new_exec

    net_saving = max(0, (target_node.finished_time_ms or 0) - sim_finish.get(target_id, 0))
    upstream_ready = max(
        (sim_finish[i] for i in graph.parents[target_id] if i in sim_finish), default=None
    )
    return net_saving, competing_task, upstream_ready


def _flow_origin_ms(graph: FlowGraph, fallback_ms: int) -> int:
    anchor = graph.nodes.get(graph.anchor_instance_id)
    if anchor is None:
        return fallback_ms

    # Walk only non-pruned upstream ancestors (plus anchor) so downstream nodes,
    # early Slack-pruned cold branches, cross-Bizdate external upstreams, and
    # earlier Normal external runs cannot pull a flow/backfill origin back by days.
    reachable_ids: set[int] = {anchor.instance_id}
    queue: deque[int] = deque([anchor.instance_id])
    while queue:
        nid = queue.popleft()
        for pid in graph.parents.get(nid, ()):
            pnode = graph.nodes.get(pid)
            if pnode is None or pnode.pruned_by_slack or pid in reachable_ids:
                continue
            reachable_ids.add(pid)
            queue.append(pid)

    anchor_bz = anchor.bizdate_ms
    anchor_wf = anchor.workflow_instance_type
    scoped_nodes = [
        graph.nodes[nid]
        for nid in reachable_ids
        if not graph.nodes[nid].pruned_by_slack
        and (anchor_bz <= 0 or graph.nodes[nid].bizdate_ms == anchor_bz)
        and (not anchor_wf or graph.nodes[nid].workflow_instance_type == anchor_wf)
    ]
    candidates = [
        ts
        for n in scoped_nodes
        for ts in (n.waiting_resource_time_ms, n.started_time_ms, n.finished_time_ms)
        if ts and ts > 0
    ]
    if candidates:
        return min(candidates)

    anchor_candidates = [
        ts
        for ts in (
            anchor.waiting_trigger_time_ms,
            anchor.waiting_resource_time_ms,
            anchor.started_time_ms,
            anchor.finished_time_ms,
        )
        if ts and ts > 0
    ]
    return min(anchor_candidates) if anchor_candidates else fallback_ms


def _topological_order(graph: FlowGraph) -> list[int]:
    degree = {i: len(graph.parents[i]) for i in graph.nodes}
    ready = deque(sorted(i for i in degree if not degree[i]))
    ordered = []
    while ready:
        i = ready.popleft()
        ordered.append(i)
        for child in sorted(graph.children[i]):
            degree[child] -= 1
            if degree[child] == 0:
                ready.append(child)
    # A partial sort is not a schedule.
    return ordered if len(ordered) == len(graph.nodes) else []


def reachable(graph, adjacency):
    seen = set()
    stack = [graph.anchor_instance_id]
    while stack:
        i = stack.pop()
        if i not in seen:
            seen.add(i)
            stack.extend(adjacency[i])
    return seen


def waits(graph, node):
    return decompose_node_schedule_wait(
        node, [graph.nodes[i] for i in graph.parents[node.instance_id]]
    )


def metrics(graph, node):
    w = waits(graph, node)
    started, end = node.started_time_ms, node.finished_time_ms
    trigger, queue = node.trigger_time_ms, node.waiting_resource_time_ms
    parent_ready = w["max_parent_finish_ms"]
    ready = max(parent_ready or 0, trigger or 0)
    if not parent_ready and node.workflow_instance_type != "Normal":
        ready = max(ready, node.waiting_trigger_time_ms or queue or 0)
    return {
        "trigger_gate_sec": w["trigger_gate_wait_ms"] / 1000
        if parent_ready and trigger and started
        else None,
        "dispatch_gap_sec": (queue - ready) / 1000 if queue and ready and queue >= ready else None,
        "resource_queue_sec": (started - queue) / 1000
        if queue and started and started >= queue
        else None,
        "exec_sec": (end - started) / 1000 if end and started and end >= started else None,
        "trigger_to_finish_sec": (end - trigger) / 1000
        if trigger and end and end >= trigger and node.workflow_instance_type == "Normal"
        else None,
    }
