"""Bounded two-cycle timeline layout shared with the OpenClaw job diagnosis report."""

from __future__ import annotations

import datetime as dt
from collections import deque
from typing import Any

from ..workflows.instance_graph import (
    SHANGHAI_TZ,
    CycleKey,
    FlowGraph,
    TaskNode,
    _topological_order,
    decompose_node_schedule_wait,
    format_bizdate_ms,
    metrics,
)


def _fmt_dur_short(sec: float) -> str:
    s = abs(float(sec))
    if s < 10 and round(s, 1) != int(round(s)):
        return f"{s:.1f}s"
    if s < 90:
        return f"{int(round(s))}s"
    if s < 600:
        mins = round(s / 60.0, 1)
        return f"{int(mins)}m" if mins == int(mins) else f"{mins:.1f}m"
    if s < 36_000:
        return f"{int(round(s / 60.0))}m"
    hrs = round(s / 3600.0, 1)
    return f"{int(hrs)}h" if hrs == int(hrs) else f"{hrs:.1f}h"


def _fmt_signed_dur_short(delta_sec: float) -> str:
    sign = "+" if delta_sec >= 0 else "-"
    return f"{sign}{_fmt_dur_short(abs(delta_sec))}"


def _start_wait_label(graph: FlowGraph, node: TaskNode, seconds: float) -> str:
    # Without the resource-wait timestamp we cannot attribute the gap to either stage.
    stages = metrics(graph, node)
    dispatch, queue = stages["dispatch_gap_sec"], stages["resource_queue_sec"]
    if dispatch is None or queue is None:
        return f"启动前等待 {_fmt_dur_short(seconds)}"
    if not dispatch:
        return f"资源排队 {_fmt_dur_short(queue)}"
    if not queue:
        return f"调度间隔 {_fmt_dur_short(dispatch)}"
    return f"调度间隔 {_fmt_dur_short(dispatch)} · 排队 {_fmt_dur_short(queue)}"


def _short_label(text: str, limit: int = 16) -> str:
    clean = str(text or "").strip()
    if len(clean) <= limit:
        return clean
    return "…" + clean[-max(1, limit - 1) :]


def _format_axis_tick(sec: float, *, mode: str, span_sec: float) -> str:
    if mode != "wallclock":
        if span_sec <= 240:
            return f"+{int(round(sec))}s"
        return f"+{_fmt_dur_short(sec)}"
    neg = sec < 0
    val = abs(int(round(sec)))
    days = val // 86400
    rem = val % 86400
    hh = rem // 3600
    mm = (rem % 3600) // 60
    ss = rem % 60
    clock = f"{hh:02d}:{mm:02d}:{ss:02d}" if span_sec <= 900 else f"{hh:02d}:{mm:02d}"
    if neg:
        return f"-{days}d {clock}" if days > 0 else f"-{clock}"
    if days > 0:
        return f"+{days}d {clock}"
    return clock


def _dag_chart_ancestors(
    graph: FlowGraph,
    *,
    base_zero: int,
    use_scheduled_wallclock: bool,
) -> set[int]:
    anchor = graph.nodes.get(graph.anchor_instance_id)
    if anchor is None:
        return set()
    visited: set[int] = {anchor.instance_id}
    queue: deque[int] = deque([anchor.instance_id])
    while queue:
        nid = queue.popleft()
        for pid in graph.parents.get(nid, ()):
            pnode = graph.nodes.get(pid)
            if pnode is None or pnode.is_virtual_root or pid in visited:
                continue
            if pnode.pruned_by_slack:
                same_cycle = (anchor.bizdate_ms <= 0 or pnode.bizdate_ms == anchor.bizdate_ms) and (
                    not anchor.workflow_instance_type
                    or pnode.workflow_instance_type == anchor.workflow_instance_type
                )
                p_ts = pnode.started_time_ms or pnode.finished_time_ms or 0
                in_window = (
                    p_ts >= base_zero - 6 * 3600 * 1000
                    if use_scheduled_wallclock
                    else p_ts >= base_zero - 60_000
                )
                if same_cycle and p_ts > 0 and in_window:
                    visited.add(pid)
                continue
            visited.add(pid)
            queue.append(pid)
    return visited


def build_baseline_dag_chart_spec(
    *,
    cur_graph: FlowGraph,
    ref_graph: FlowGraph,
    cur_crit_ids: list[int],
    ref_crit_ids: list[int],
    cur_base_zero: int,
    ref_base_zero: int,
    use_scheduled_wallclock: bool,
    ref_by_key: dict[CycleKey, TaskNode],
    top_anomalies: list[dict[str, Any]],
    baseline_sla: dict[str, Any] | None,
    cur_finish_offset_sec: float | None,
    ref_finish_offset_sec: float | None,
    cur_flow_span_sec: float | None,
    ref_flow_span_sec: float | None,
    anchor_finish_drift_sec: float | None,
    eval_now_ms: int,
) -> dict[str, Any]:
    """Build compact, bounded cross-cycle timeline DAG reconciliation chart specification."""
    cur_anchor = cur_graph.nodes[cur_graph.anchor_instance_id]
    cur_anchor_bz = cur_anchor.bizdate_ms
    cur_anc = _dag_chart_ancestors(
        cur_graph,
        base_zero=cur_base_zero,
        use_scheduled_wallclock=use_scheduled_wallclock,
    )
    ref_anc = _dag_chart_ancestors(
        ref_graph,
        base_zero=ref_base_zero,
        use_scheduled_wallclock=use_scheduled_wallclock,
    )

    crit = [nid for nid in cur_crit_ids if nid in cur_anc] or [cur_anchor.instance_id]
    # Use the same rows in both cycles. Each row is a real chain, not a
    # time-sorted collection of branches. A shared predecessor gets its own
    # row; a join can therefore receive several arrows from different rows.
    trunk = list(crit)
    while len(cur_graph.parents[trunk[0]]) == 1:
        trunk.insert(0, next(iter(cur_graph.parents[trunk[0]])))
    first_join = next((i for i, n in enumerate(trunk) if len(cur_graph.parents[n]) > 1), 0)
    trunk = trunk[first_join:]

    def key(nid):
        return cur_graph.nodes[nid].cycle_align_key(cur_anchor_bz)

    gate_num_by_key = {
        key(n): i for i, n in enumerate((n for n in trunk if len(cur_graph.parents[n]) > 1), 1)
    }
    remaining = cur_anc.difference(trunk)
    chains = []
    for tail in reversed(_topological_order(cur_graph)):
        if tail not in remaining:
            continue
        chain = [tail]
        remaining.remove(tail)
        while len(cur_graph.parents[chain[-1]]) == 1:
            parent = next(iter(cur_graph.parents[chain[-1]]))
            if parent not in remaining or len(cur_graph.children[parent] & cur_anc) != 1:
                break
            chain.append(parent)
            remaining.remove(parent)
        chains.append(chain[::-1])

    # Keep siblings near their shared input, so dependency arrows cross fewer rows.
    def branch_order(chain):
        sources = cur_graph.parents[chain[0]] & cur_anc
        group = min(sources) if sources else chain[0]
        return (group, bool(sources), -cur_graph.nodes[chain[-1]].finished_time_ms, chain[-1])

    chains.sort(key=branch_order)
    branch_keys = [[key(i) for i in chain] for chain in chains]
    trunk_keys = [key(i) for i in trunk]

    anom_by_cur_iid = {int(a["current_instance_id"]): a for a in top_anomalies}
    cur_keys_all = {cur_graph.nodes[nid].cycle_align_key(cur_anchor_bz) for nid in cur_anc}
    anchor_key = cur_anchor.cycle_align_key(cur_anchor_bz)

    def _build_band(
        graph: FlowGraph,
        anc_ids: set[int],
        base_zero: int,
        role: str,
        crit_ids: list[int],
    ) -> tuple[dict[str, Any], dict[CycleKey, tuple[str, float]]]:
        band_anchor_bz = graph.nodes[graph.anchor_instance_id].bizdate_ms
        nodes_by_key = {
            graph.nodes[i].cycle_align_key(band_anchor_bz): graph.nodes[i] for i in anc_ids
        }
        crit_set = set(crit_ids)

        # Compute latest executed offset in this graph for placing NotRun placeholders.
        executed_end_secs: list[float] = []
        for nid in anc_ids:
            ft = graph.nodes[nid].finished_time_ms or graph.nodes[nid].started_time_ms
            if ft and ft > 0:
                executed_end_secs.append((ft - base_zero) / 1000.0)
        fallback_notrun_sec = max(executed_end_secs, default=0.0) + 10.0

        lanes_out: list[dict[str, Any]] = []
        key_to_item: dict[CycleKey, tuple[str, float]] = {}

        lane_specs = []
        for idx, keys in enumerate(branch_keys):
            nodes = [nodes_by_key[k] for k in keys]
            label = f"分支 {chr(65 + idx)}" if idx < 26 else f"分支 {idx + 1}"
            highlight = any(n.instance_id in crit_set for n in nodes)
            if highlight:
                label += " · 关键"
            lane_specs.append((f"branch_{idx}", label, nodes, highlight))

        trunk_label = "汇合主干 → 尾" if branch_keys else "主干链路 → 尾"
        lane_specs.append(("trunk", trunk_label, [nodes_by_key[k] for k in trunk_keys], False))

        def _is_foldable_normal(node: TaskNode) -> bool:
            nkey = node.cycle_align_key(band_anchor_bz)
            if node.status != "Success":
                return False
            if nkey == anchor_key or nkey in gate_num_by_key:
                return False
            if role == "current":
                if node.instance_id in anom_by_cur_iid:
                    return False
                if nkey not in ref_by_key:
                    return False
                rpair = ref_by_key[nkey]
                if abs(node.exec_duration_ms - rpair.exec_duration_ms) >= 30_000:
                    return False
            else:
                if nkey not in cur_keys_all:
                    return False
            p_nodes = [
                graph.nodes[p] for p in graph.parents.get(node.instance_id, ()) if p in anc_ids
            ]
            w_info = decompose_node_schedule_wait(node, p_nodes)
            if w_info["self_wait_after_ready_ms"] >= 20_000 or w_info["rerun_count"] > 0:
                return False
            return True

        item_for_node = {}
        for lane_id, lane_label, l_nodes, highlight in lane_specs:
            # Group consecutive foldable normal nodes when lane has >= 4 nodes.
            enable_fold = len(l_nodes) >= 4
            groups: list[list[TaskNode]] = []
            for n in l_nodes:
                if (
                    enable_fold
                    and groups
                    and graph.parents[n.instance_id] == {groups[-1][-1].instance_id}
                    and graph.children[groups[-1][-1].instance_id] & anc_ids == {n.instance_id}
                    and _is_foldable_normal(n)
                    and all(_is_foldable_normal(prev_n) for prev_n in groups[-1])
                ):
                    groups[-1].append(n)
                else:
                    groups.append([n])

            items: list[dict[str, Any]] = []
            for grp_idx, grp in enumerate(groups):
                if len(grp) >= 2:
                    starts = [
                        x.started_time_ms or x.finished_time_ms
                        for x in grp
                        if (x.started_time_ms or x.finished_time_ms)
                    ]
                    ends = [
                        x.finished_time_ms or x.started_time_ms
                        for x in grp
                        if (x.finished_time_ms or x.started_time_ms)
                    ]
                    s_sec = round(((min(starts) if starts else base_zero) - base_zero) / 1000.0, 1)
                    e_sec = round(
                        max(s_sec, ((max(ends) if ends else base_zero) - base_zero) / 1000.0),
                        1,
                    )
                    dur_label = _fmt_dur_short(max(0.0, e_sec - s_sec))
                    cap_title = (
                        f"前置{len(grp)}节点 ({dur_label})"
                        if grp_idx == 0
                        else f"{_short_label(grp[0].task_name, 8)}..{_short_label(grp[-1].task_name, 8)} ({dur_label})"
                    )
                    item_id = f"{role}_{lane_id}_chain_{grp_idx}"
                    for member in grp:
                        item_for_node[member.instance_id] = item_id
                    items.append(
                        {
                            "id": item_id,
                            "task_id": 0,
                            "task_name": cap_title,
                            "label": cap_title,
                            "start_sec": s_sec,
                            "end_sec": e_sec,
                            "category": "chain",
                        }
                    )
                    continue

                node = grp[0]
                p_nodes = [
                    graph.nodes[p] for p in graph.parents.get(node.instance_id, ()) if p in anc_ids
                ]
                w_info = decompose_node_schedule_wait(node, p_nodes)
                is_not_run = node.status == "NotRun" or not (
                    node.started_time_ms or node.finished_time_ms
                )
                if is_not_run:
                    parent_ends = [
                        (p.finished_time_ms - base_zero) / 1000.0
                        for p in p_nodes
                        if p.finished_time_ms
                    ]
                    s_sec = round(max(parent_ends, default=fallback_notrun_sec), 1)
                    e_sec = s_sec
                else:
                    s_ms = node.started_time_ms or node.finished_time_ms or base_zero
                    e_ms = node.finished_time_ms or (
                        max(s_ms + 1000, eval_now_ms) if node.status == "Running" else s_ms
                    )
                    s_sec = round((s_ms - base_zero) / 1000.0, 1)
                    e_sec = round(max(s_sec, (e_ms - base_zero) / 1000.0), 1)

                wait_start_sec: float | None = None
                wait_kind: str | None = None
                wait_label = ""
                if not is_not_run:
                    trig_s = w_info["trigger_gate_wait_ms"] / 1000.0
                    start_wait_s = (
                        w_info["resource_group_queue_ms"] + w_info["dispatch_or_rerun_gap_ms"]
                    ) / 1000.0
                    total_wait_s = w_info["self_wait_after_ready_ms"] / 1000.0
                    if trig_s >= 15.0:
                        wait_kind = "trigger_gate"
                        wait_start_sec = round(s_sec - total_wait_s, 1)
                        wait_label = f"定时空档 {_fmt_dur_short(trig_s)}"
                    elif start_wait_s >= 15.0 or w_info["rerun_count"] > 0:
                        wait_kind = "queue_or_rerun"
                        wait_start_sec = round(s_sec - start_wait_s, 1)
                        wait_label = (
                            f"重试{w_info['rerun_count']}次 ({_fmt_dur_short(start_wait_s)})"
                            if w_info["rerun_count"] > 0
                            else _start_wait_label(graph, node, start_wait_s)
                        )

                exec_s = max(0.0, e_sec - s_sec)
                short_name = _short_label(node.task_name or str(node.task_id), 14)
                bar_label = (
                    f"{short_name}" if is_not_run else f"{short_name} ({_fmt_dur_short(exec_s)})"
                )
                top_note = ""
                bottom_note = ""

                nkey = node.cycle_align_key(band_anchor_bz)
                if is_not_run:
                    category = "not_run"
                    bottom_note = f"未运行({node.status or 'NotRun'})"
                elif node.status == "Failure":
                    category = "slow"
                    bottom_note = "执行失败(Failure)"
                elif role == "current" and nkey not in ref_by_key:
                    category = "slow"
                    bottom_note = f"新增当期依赖 ({_fmt_dur_short(exec_s)})"
                else:
                    anom = anom_by_cur_iid.get(node.instance_id) if role == "current" else None
                    rpair = ref_by_key.get(nkey) if role == "current" else None
                    ref_exec_s = (rpair.exec_duration_ms / 1000.0) if rpair else 0.0
                    exec_delta_s = exec_s - ref_exec_s if rpair else 0.0
                    is_exec_slow = role == "current" and (
                        (anom is not None and anom["anomaly_type"] == "execution_slow")
                        or (rpair is not None and exec_delta_s >= max(15.0, 0.25 * ref_exec_s))
                    )
                    if is_exec_slow:
                        category = "slow"
                        ratio = (
                            f" ({exec_s / ref_exec_s:.1f}x)"
                            if ref_exec_s >= 5.0 and (exec_s / ref_exec_s) >= 1.4
                            else ""
                        )
                        bottom_note = f"{_fmt_signed_dur_short(exec_delta_s)}{ratio}"
                    elif nkey in gate_num_by_key:
                        category = "gate"
                        gnum = gate_num_by_key[nkey]
                        bottom_note = f"门{gnum}:{_short_label(node.task_name, 11)}"
                    elif (
                        role == "current"
                        and anom is not None
                        and anom["anomaly_type"] == "scheduling_delay"
                    ):
                        category = "gate"
                        w_delta = anom["metrics"]["self_wait_delta_sec"]
                        bottom_note = f"等待 {_fmt_signed_dur_short(w_delta)}"
                    else:
                        category = (
                            "normal"
                            if (node.instance_id in crit_set or lane_id == "trunk")
                            else "chain"
                        )

                if nkey == anchor_key and not is_not_run and not bottom_note:
                    bottom_note = f"末端 ({_fmt_dur_short(exec_s)})"

                item_id = f"{role}_{node.instance_id}"
                item_for_node[node.instance_id] = item_id
                item_obj: dict[str, Any] = {
                    "id": item_id,
                    "task_id": node.task_id,
                    "task_name": _short_label(node.task_name, 32),
                    "label": bar_label,
                    "start_sec": s_sec,
                    "end_sec": e_sec,
                    "category": category,
                }
                if wait_start_sec is not None:
                    item_obj["wait_start_sec"] = wait_start_sec
                if wait_kind:
                    item_obj["wait_kind"] = wait_kind
                if wait_label:
                    item_obj["wait_label"] = wait_label
                if top_note:
                    item_obj["top_note"] = top_note
                if bottom_note:
                    item_obj["bottom_note"] = bottom_note
                items.append(item_obj)
                if not is_not_run:
                    key_to_item[nkey] = (item_id, e_sec)

            lane_obj: dict[str, Any] = {
                "id": f"{role}_{lane_id}",
                "label": lane_label,
                "items": items,
            }
            if highlight:
                lane_obj["highlight"] = True
            lanes_out.append(lane_obj)

        # Project the actual dependencies onto the displayed items. A folded
        # chain has no edge to itself. Refuse oversized charts in the renderer
        # instead of silently deleting branches or fabricating shortcuts.
        edges = {
            (item_for_node[i], item_for_node[j])
            for i in anc_ids
            for j in graph.children[i] & anc_ids
            if item_for_node[i] != item_for_node[j]
        }
        edges_out = [{"from": a, "to": b} for a, b in sorted(edges)]

        anchor_node = graph.nodes[graph.anchor_instance_id]
        bz_short = format_bizdate_ms(anchor_node.bizdate_ms)[5:]  # MM-DD
        band_title = f"基线期 {bz_short}" if role == "reference" else f"当期 {bz_short}"
        if anchor_node.status == "Success" and anchor_node.finished_time_ms:
            fin_clock = dt.datetime.fromtimestamp(
                anchor_node.finished_time_ms / 1000.0, tz=SHANGHAI_TZ
            ).strftime("%H:%M")
            if role == "reference":
                sub = (
                    f"{fin_clock} 跑完"
                    if use_scheduled_wallclock
                    else f"历时 {_fmt_dur_short(ref_flow_span_sec or 0.0)} ({fin_clock}完)"
                )
            else:
                drift_tag = (
                    f" ({_fmt_signed_dur_short(anchor_finish_drift_sec)})"
                    if isinstance(anchor_finish_drift_sec, (int, float))
                    else ""
                )
                sub = (
                    f"{fin_clock} 完{drift_tag}"
                    if use_scheduled_wallclock
                    else f"历时 {_fmt_dur_short(cur_flow_span_sec or 0.0)}{drift_tag}"
                )
        else:
            sub = f"未完成 ({anchor_node.status or 'NotRun'})"

        return (
            {
                "role": role,
                "label": band_title,
                "sublabel": sub,
                "lanes": lanes_out,
                "edges": edges_out,
            },
            key_to_item,
        )

    ref_band, ref_key_items = _build_band(
        ref_graph, ref_anc, ref_base_zero, "reference", ref_crit_ids
    )
    cur_band, cur_key_items = _build_band(
        cur_graph, cur_anc, cur_base_zero, "current", cur_crit_ids
    )

    all_points: list[float] = []
    for band in (ref_band, cur_band):
        for lane in band["lanes"]:
            for it in lane["items"]:
                all_points.append(float(it["start_sec"]))
                all_points.append(float(it["end_sec"]))
                if isinstance(it.get("wait_start_sec"), (int, float)):
                    all_points.append(float(it["wait_start_sec"]))

    raw_min = min(all_points, default=0.0)
    raw_max = max(all_points, default=60.0)
    if raw_max <= raw_min:
        raw_max = raw_min + 60.0

    axis_mode = "wallclock" if use_scheduled_wallclock else "elapsed"
    sla_marker: dict[str, Any] | None = None
    sla_off_note = ""
    if (
        axis_mode == "wallclock"
        and isinstance(baseline_sla, dict)
        and isinstance(baseline_sla.get("sla_offset_sec"), (int, float))
    ):
        sla_sec = float(baseline_sla["sla_offset_sec"])
        sla_time = str(baseline_sla.get("sla_time") or "")
        sla_label = "当期承诺" if baseline_sla.get("verified") else "当前配置"
        # Keep SLA line on canvas when comparable to observed execution window; otherwise
        # note SLA in subtitle so short test windows do not compress into a 2px sliver.
        if (raw_min - 7200.0) <= sla_sec <= max(raw_max * 2.2, raw_max + 3600.0):
            sla_marker = {
                "sec": round(sla_sec, 1),
                "label": f"{sla_label} {sla_time}",
                "style": "sla",
            }
            raw_min = min(raw_min, sla_sec)
            raw_max = max(raw_max, sla_sec)
        else:
            sla_off_note = f"｜{sla_label} {sla_time}"

    if sla_marker is None:
        ref_line_sec = ref_finish_offset_sec if axis_mode == "wallclock" else ref_flow_span_sec
        if isinstance(ref_line_sec, (int, float)):
            ref_lbl = _format_axis_tick(
                float(ref_line_sec), mode=axis_mode, span_sec=max(60.0, raw_max - raw_min)
            )
            sla_marker = {
                "sec": round(float(ref_line_sec), 1),
                "label": f"基准完成 {ref_lbl}",
                "style": "ref_finish",
            }

    if axis_mode == "elapsed":
        axis_min = min(0.0, raw_min)
    elif 0.0 <= raw_min <= 1800.0 and raw_max >= 3600.0:
        axis_min = 0.0
    else:
        axis_min = raw_min - max(10.0, (raw_max - raw_min) * 0.04)

    span = max(30.0, raw_max - axis_min)
    step_choices = (
        5,
        10,
        15,
        30,
        60,
        120,
        300,
        600,
        900,
        1800,
        3600,
        7200,
        10800,
        14400,
        21600,
        43200,
        86400,
        172800,
        345600,
        604800,
    )
    step = step_choices[-1]
    for cand_step in step_choices:
        if span / cand_step <= 10.5:
            step = cand_step
            break

    import math

    while True:
        tick_start = math.floor(axis_min / step) * step
        tick_end = math.ceil((raw_max + span * 0.05) / step) * step
        if tick_end <= tick_start:
            tick_end = tick_start + step
        if (tick_end - tick_start) // step + 1 <= 16:
            break
        step *= 2
    final_span = float(tick_end - tick_start)
    ticks = [
        {
            "sec": float(t),
            "label": _format_axis_tick(float(t), mode=axis_mode, span_sec=final_span),
        }
        for t in range(int(tick_start), int(tick_end) + 1, int(step))
    ]

    # Build cross-band gate & terminal drift connectors (up to 4 key checkpoints).
    ordered_checkpoints: list[tuple[CycleKey, str]] = []
    for ak, gnum in sorted(gate_num_by_key.items(), key=lambda kv: kv[1]):
        if ak != anchor_key:
            ordered_checkpoints.append((ak, f"门{gnum}"))
    if len(ordered_checkpoints) > 3:
        ordered_checkpoints = [
            ordered_checkpoints[0],
            ordered_checkpoints[-2],
            ordered_checkpoints[-1],
        ]
    ordered_checkpoints.append((anchor_key, "末端"))

    gate_connectors: list[dict[str, Any]] = []
    for ak, prefix in ordered_checkpoints:
        r_hit = ref_key_items.get(ak)
        c_hit = cur_key_items.get(ak)
        if r_hit is None or c_hit is None:
            continue
        delta_s = round(c_hit[1] - r_hit[1], 1)
        node_name = _short_label(
            (ref_by_key.get(ak) or cur_anchor).task_name
            if ak != anchor_key
            else cur_anchor.task_name,
            12,
        )
        if delta_s > 0:
            trend = f"晚 {_fmt_dur_short(delta_s)}"
        elif delta_s < 0:
            trend = f"早 {_fmt_dur_short(abs(delta_s))}"
        else:
            trend = "持平"
        gate_connectors.append(
            {
                "ref_item_id": r_hit[0],
                "cur_item_id": c_hit[0],
                "ref_sec": round(r_hit[1], 1),
                "cur_sec": round(c_hit[1], 1),
                "delta_sec": delta_s,
                "label": f"{prefix} ({node_name}) {trend}",
            }
        )

    axis_desc = (
        f"横轴为 {ticks[0]['label']}–{ticks[-1]['label']} 运行日真实时钟，上下对齐基线期与当期轨迹{sla_off_note}"
        if axis_mode == "wallclock"
        else f"横轴为 {ticks[0]['label']}–{ticks[-1]['label']} 流程相对执行历时，上下对齐基线期与当期补数/非周期轨迹"
    )
    anchor_title = _short_label(cur_anchor.task_name or str(cur_anchor.task_id), 24)
    spec = {
        "kind": "baseline_dag_timeline_v1",
        "title": f"跨期时间轴 DAG 对账图（末端 {anchor_title} · {cur_anchor.task_id}）",
        "subtitle": axis_desc,
        "axis": {
            "mode": axis_mode,
            "min_sec": float(tick_start),
            "max_sec": float(tick_end),
            "ticks": ticks,
            "sla_marker": sla_marker,
        },
        "bands": [ref_band, cur_band],
        "gate_connectors": gate_connectors,
    }
    return spec
