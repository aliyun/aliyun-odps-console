"""Compare two immutable DataWorks observations without network access."""

from __future__ import annotations

from collections import defaultdict
from itertools import combinations

from .instance_graph import (
    DAY,
    _compute_depths,
    _flow_origin_ms,
    _topological_order,
    metrics,
    reachable,
    simulate_scenario_ms,
    timestamp,
    waits,
)
from .instance_snapshot import _time, coverage, target


def _groups(graph):
    anchor = graph.nodes[graph.anchor_instance_id]
    groups = defaultdict(list)
    for i in sorted(reachable(graph, graph.parents)):
        node = graph.nodes[i]
        groups[node.cycle_align_key(anchor.bizdate_ms)].append(node)
    return groups


def _critical(graph):
    """Retain all tied drivers, plus one deterministic lane for the SVG."""
    drivers = {}
    todo = [graph.anchor_instance_id]
    while todo:
        i = todo.pop()
        if i in drivers:
            continue
        parents = graph.parents[i]
        last = max((graph.nodes[p].finished_time_ms for p in parents), default=0)
        floor = graph.nodes[i].trigger_time_ms or 0
        drivers[i] = sorted(
            p for p in parents if last >= floor and graph.nodes[p].finished_time_ms == last
        )
        todo.extend(drivers[i])
    path = [graph.anchor_instance_id]
    while drivers[path[-1]]:
        path.append(drivers[path[-1]][0])
    return path[::-1], drivers


def _diff(cur, ref):
    delta = round(cur - ref, 3) if cur is not None and ref is not None else None
    return dict(reference=ref, current=cur, delta=delta)


def _job(node):
    return {"project": node.mc_project, "instance_id": node.mc_instance}


def _upstream_wait(node, ready):
    if not ready or not node.trigger_time_ms:
        return None
    return max(0, ready - node.trigger_time_ms) / 1000


def _schedule_scenarios(graph, order, deadline):
    """Change only a late target gate. Keep actual upstream finishes and local work."""
    target = graph.nodes[graph.anchor_instance_id]
    trigger = target.trigger_time_ms
    upstream = waits(graph, target)["max_parent_finish_ms"]
    if (
        deadline is None
        or not trigger
        or trigger <= deadline
        or not upstream
        or upstream >= trigger
        or target.run_number != 1
        or any(
            node.workflow_instance_type != "Normal"
            or node.bizdate_ms != target.bizdate_ms
            or node.project_id != target.project_id
            or node.environment != target.environment
            for node in (graph.nodes[i] for i in order)
        )
    ):
        return []
    local = target.finished_time_ms - trigger
    minute = 60000
    due = deadline // minute * minute
    latest = (deadline - local) // minute * minute
    options = {trigger, due, due - minute, due - 2 * minute, due + minute, latest}
    rows = []
    for gate in sorted(options):
        if gate != trigger and (gate > trigger or gate < target.bizdate_ms + DAY):
            continue
        finish = max(upstream, gate) + local
        rows.append(
            dict(
                trigger_at=timestamp(gate),
                finished_at=timestamp(finish),
                margin_sec=(deadline - finish) / 1000,
            )
        )
    return rows


def _scenarios(out, graph, order, changes, singles, deadline, warnings):
    # The selected tasks are ordered once so equally good smallest subsets
    # always resolve the same way, independent of graph traversal order.
    selected = sorted(out["candidates"], key=lambda c: c["task_id"])
    ids = [int(c["current_dw_instance_id"]) for c in selected]
    anchor = graph.anchor_instance_id
    end = graph.nodes[anchor].finished_time_ms

    def replay(subset):
        if len(subset) == 1:
            return singles[subset[0]]
        return simulate_scenario_ms(graph, order, anchor, {i: changes[i] for i in subset})

    if len({c["task_id"] for c in selected}) != len(ids):
        # The same task may appear on several business dates or periods.
        out["combined_net_saving_sec"] = replay(ids)[0] / 1000
        warnings.append("Repeated candidate task IDs across cycles. Subset comparison omitted.")
        return
    for count in range(len(ids) + 1):
        for subset in combinations(ids, count):
            net, _, upstream = replay(subset)
            finish = end - net
            out["scenarios"].append(
                dict(
                    task_ids=[str(graph.nodes[i].task_id) for i in subset],
                    net_saving_sec=net / 1000,
                    upstream_ready_at=timestamp(upstream),
                    finished_at=timestamp(finish),
                    margin_sec=(deadline - finish) / 1000 if deadline is not None else None,
                )
            )
    best = max(out["scenarios"], key=lambda row: row["net_saving_sec"])
    out["combined_net_saving_sec"] = best["net_saving_sec"]
    out["minimal_task_ids"] = best["task_ids"]


def compare_graphs(cur, ref, selection, sla, warnings):
    a = cur.nodes[cur.anchor_instance_id]
    out = dict(
        schema="dataworks.instance.compare.v1",
        outcome="inconclusive",
        reason=None,
        workspace_id=str(a.project_id),
        environment=a.environment,
        workflow_type=a.workflow_instance_type,
        current=target(cur),
        reference=target(ref) if ref else None,
        selection=selection,
        coverage=dict(current=coverage(cur), reference=coverage(ref) if ref else None),
        sla=sla,
        basis=None,
        finish_drift_sec=None,
        flow_span_drift_sec=None,
        critical_path_switched=None,
        stages=[],
        candidates=[],
        combined_net_saving_sec=None,
        minimal_task_ids=[],
        scenarios=[],
        schedule_scenarios=[],
        artifacts=[],
    )

    def stop(reason):
        out["reason"] = reason
        warnings.append("Comparison incomplete: " + reason)
        return out, None

    if ref is None:
        return stop(selection)
    b = ref.nodes[ref.anchor_instance_id]
    if a.instance_id == b.instance_id:
        return stop("same_instance")
    if a.project_id != b.project_id or a.environment != b.environment or not a.environment:
        return stop("scope_mismatch")
    if a.workflow_instance_type != b.workflow_instance_type or a.workflow_instance_type not in {
        "Normal",
        "ManualFlow",
        "ManualWorkflow",
        "SupplementData",
    }:
        return stop("workflow_mismatch")
    groups, before = _groups(cur), _groups(ref)
    keys = sorted(groups.keys() | before.keys())
    conflicts = [
        dict(
            task_id=str(k[2]),
            period_number=k[3],
            biz_day_offset=k[4] // DAY,
            current_dw_instances=[str(n.instance_id) for n in groups.get(k, [])],
            reference_dw_instances=[str(n.instance_id) for n in before.get(k, [])],
        )
        for k in keys
        if k[2] <= 0
        or not k[1]
        or k[3] <= 0
        or len(groups.get(k, [])) > 1
        or len(before.get(k, [])) > 1
    ]
    if conflicts:
        out["conflicts"] = conflicts
        return stop("ambiguous_alignment")
    if (a.task_id, a.period_number) != (b.task_id, b.period_number):
        return stop("target_mismatch")
    for role, node in (("current", a), ("reference", b)):
        if node.status != "Success" or not node.finished_time_ms:
            return stop(role + "_unfinished")
    if not _topological_order(cur) or not _topological_order(ref):
        return stop("cyclic_dependencies")
    daily = a.workflow_instance_type == "Normal"
    base = a.bizdate_ms + DAY if daily else _flow_origin_ms(cur, 0)
    prev = b.bizdate_ms + DAY if daily else _flow_origin_ms(ref, 0)
    offset = (a.finished_time_ms - base) / 1000
    ref_offset = (b.finished_time_ms - prev) / 1000
    marker = None
    deadline = None
    if daily and sla.get("state") == "verified":
        # Both the live reader and the snapshot loader validate cycle identity.
        # Only project a margin when that settlement matches this exact finish.
        evidence = sla["evidence"]
        committed = evidence["committed_at"]
        if (
            evidence["dw_instance_id"] == str(a.instance_id)
            and _time(evidence["finished_at"]) == a.finished_time_ms
        ):
            deadline = _time(committed)
        # The baseline margin and the drift from the reference are independent.
        marker = dict(
            sla_offset_sec=(_time(committed) - base) / 1000,
            sla_time=committed[5:16].replace("T", " "),
            verified=True,
        )
    elif daily and sla.get("state") == "current_config" and sla.get("configured_time"):
        hour, minute = map(int, sla["configured_time"].split(":"))
        config_offset = 3600 * hour + 60 * minute
        out["sla"] = dict(sla, vs_current_config_sec=round(offset - config_offset, 3))
        marker = dict(sla_offset_sec=config_offset, sla_time=sla["configured_time"])
    if daily:
        out.update(
            basis="scheduled_finish_wallclock", finish_drift_sec=round(offset - ref_offset, 3)
        )
    if any(c["truncated"] for c in out["coverage"].values()):
        return stop("partial_graph")
    if groups.keys() != before.keys():
        out.update(
            added=[str(groups[k][0].instance_id) for k in keys if k not in before],
            removed=[str(before[k][0].instance_id) for k in keys if k not in groups],
        )
        return stop("topology_changed")

    def parents(g, node, root):
        return {g.nodes[i].cycle_align_key(root.bizdate_ms) for i in g.parents[node.instance_id]}

    for k in keys:
        x, y = groups[k][0], before[k][0]
        if parents(cur, x, a) != parents(ref, y, b):
            return stop("topology_changed")
        if x.task_type != y.task_type or x.workflow_instance_type != y.workflow_instance_type:
            return stop("node_type_mismatch")
        for g, node in ((cur, x), (ref, y)):
            if node.status != "Success" or not node.started_time_ms or not node.finished_time_ms:
                return stop("incomplete_node")
            if node.trigger_time_ms and node.trigger_time_ms > node.started_time_ms:
                return stop("inconsistent_timing")
            if node.started_time_ms > node.finished_time_ms or any(
                g.nodes[p].finished_time_ms and g.nodes[p].finished_time_ms > node.started_time_ms
                for p in g.parents[node.instance_id]
            ):
                return stop("inconsistent_timing")
            if node.run_number <= 0:
                return stop("run_number_unknown")
            if node.recurrence in {"RealtimeDeprecated", "Skip", "Empty"}:
                return stop("non_executing_cycle")

    out["flow_span_drift_sec"] = _diff(
        out["current"]["flow_span_sec"], out["reference"]["flow_span_sec"]
    )["delta"]
    if not daily:
        out["basis"] = "flow_elapsed_span"
    ancestors = reachable(cur, cur.parents)
    order = [i for i in _topological_order(cur) if i in ancestors]
    depths = _compute_depths(cur, order)
    single = len(order) == 1
    out["outcome"] = "single_node" if single else "dag"
    current_path, drivers = _critical(cur)
    reference_path, old_drivers = _critical(ref)

    def signature(g, tree, root):
        return {
            g.nodes[i].cycle_align_key(root.bizdate_ms): {
                g.nodes[j].cycle_align_key(root.bizdate_ms) for j in ids
            }
            for i, ids in tree.items()
        }

    if not single:
        out["critical_paths"] = {
            "current": [cur.nodes[i].task_name for i in current_path],
            "reference": [ref.nodes[i].task_name for i in reference_path],
        }
        out["critical_drivers"] = {
            role: {str(k): list(map(str, v)) for k, v in tree.items()}
            for role, tree in (("current", drivers), ("reference", old_drivers))
        }
        out["critical_path_switched"] = signature(cur, drivers, a) != signature(ref, old_drivers, b)
    else:
        out["reason"] = (
            "virtual_root_only"
            if cur.virtual_root_count and ref.virtual_root_count
            else "no_business_upstream"
        )

    pairs = {k: before[k][0] for k in keys}
    candidates = []
    changes = {}
    singles = {}
    annotations = []
    for i in order:
        n = cur.nodes[i]
        r = pairs[n.cycle_align_key(a.bizdate_ms)]
        now, old = metrics(cur, n), metrics(ref, r)
        stage = dict(
            task_id=str(n.task_id),
            task_name=n.task_name,
            task_type=n.task_type,
            depth=depths[i],
            current_dw_instance_id=str(i),
            reference_dw_instance_id=str(r.instance_id),
            on_critical_path=i in drivers,
            run_number=_diff(n.run_number, r.run_number),
            **{
                ("queue_sec" if k == "resource_queue_sec" else k): _diff(now[k], old[k])
                for k in now
            },
        )
        wc, wr = waits(cur, n), waits(ref, r)
        current_ready, reference_ready = wc["max_parent_finish_ms"], wr["max_parent_finish_ms"]
        stage["upstream_wait_sec"] = _diff(
            _upstream_wait(n, current_ready), _upstream_wait(r, reference_ready)
        )
        if current_ready and reference_ready:
            stage["upstream_ready_offset_sec"] = _diff(
                (current_ready - base) / 1000, (reference_ready - prev) / 1000
            )
        out["stages"].append(stage)
        if single:
            continue
        gap = wc["post_trigger_wait_ms"]
        extra_wait = max(0, gap - wr["post_trigger_wait_ms"])
        extra_exec = max(0, n.exec_duration_ms - r.exec_duration_ms)
        # Only move a gate if its configured time actually changed between cycles.
        # A larger wait caused merely by an earlier upstream arrival is not recoverable.
        trigger = n.trigger_time_ms or 0
        gate_gain = 0
        if daily and trigger and r.trigger_time_ms:
            previous_gate = r.trigger_time_ms + base - prev
            floor = current_ready or 0
            gate_gain = max(0, trigger - max(previous_gate, floor))
            if gate_gain:
                trigger = previous_gate
        if not (extra_wait or extra_exec or gate_gain):
            continue
        changes[i] = (gap - extra_wait, n.exec_duration_ms - extra_exec, trigger)
        singles[i] = simulate_scenario_ms(cur, order, a.instance_id, {i: changes[i]})
        net, other, _ = singles[i]
        kind = "execution_slow" if extra_exec >= extra_wait + gate_gain else "scheduling_delay"
        annotations.append(
            dict(
                current_instance_id=i,
                anomaly_type=kind,
                metrics={"self_wait_delta_sec": (extra_wait + gate_gain) / 1000},
            )
        )
        candidates.append(
            dict(
                task_id=str(n.task_id),
                task_name=n.task_name,
                task_type=n.task_type,
                current_dw_instance_id=str(i),
                reference_dw_instance_id=str(r.instance_id),
                current=_job(n),
                reference=_job(r),
                anomaly_type=kind,
                exec_delta_sec=stage["exec_sec"]["delta"],
                wait_saving_sec=extra_wait / 1000,
                exec_saving_sec=extra_exec / 1000,
                trigger_shift_saving_sec=gate_gain / 1000,
                raw_saving_sec=(extra_wait + extra_exec + gate_gain) / 1000,
                terminal_net_saving_sec=net / 1000,
                competing_task=other,
            )
        )
    if single:
        return out, None
    candidates.sort(
        key=lambda item: (
            -item["terminal_net_saving_sec"],
            -item["raw_saving_sec"],
            item["task_id"],
        )
    )
    out["candidates"] = candidates[:3]
    _scenarios(out, cur, order, changes, singles, deadline, warnings)
    out["schedule_scenarios"] = _schedule_scenarios(cur, order, deadline)
    layout = dict(
        cur_graph=cur,
        ref_graph=ref,
        cur_crit_ids=current_path,
        ref_crit_ids=reference_path,
        cur_base_zero=base,
        ref_base_zero=prev,
        use_scheduled_wallclock=daily,
        ref_by_key=pairs,
        top_anomalies=annotations,
        baseline_sla=marker,
        cur_finish_offset_sec=offset,
        ref_finish_offset_sec=ref_offset,
        cur_flow_span_sec=out["current"]["flow_span_sec"],
        ref_flow_span_sec=out["reference"]["flow_span_sec"],
        anchor_finish_drift_sec=out["finish_drift_sec"] if daily else out["flow_span_drift_sec"],
        eval_now_ms=max(a.finished_time_ms, b.finished_time_ms),
    )
    return out, layout
