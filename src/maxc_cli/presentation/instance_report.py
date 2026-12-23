"""Render one comparison without a second graph crawl."""

from __future__ import annotations

import html
import json
import os
import re
from pathlib import Path

from ..exceptions import ValidationError
from ..state.permissions import (
    close_private_directory,
    open_private_directory,
    open_private_file_at,
)
from .results import _emit_envelope


def _number(value, signed=False):
    if value is None:
        return "未知"
    return (f"{value:+g}" if signed else f"{value:g}") + " 秒"


def _delta(value):
    if value is None:
        return "不可比"
    if not value:
        return "持平"
    return ("增加 " if value > 0 else "减少 ") + _number(abs(value))


def _sla(info):
    state = info["state"]
    if state == "verified":
        evidence = info["evidence"]
        verdict = (
            "已破线，超时 " + _number(info["overdue_sec"])
            if info["breached"]
            else "按时完成，提前 " + _number(info["margin_sec"])
        )
        committed = evidence["committed_at"].replace("T", " ")[:19]
        end = evidence["finished_at"].replace("T", " ")[:19]
        return f"智能基线 {info['baseline_id']}  {verdict}。当期承诺 {committed}，基线完成 {end}。"
    if state == "current_config":
        return f"智能基线当前配置 {info['configured_time']}。未核实该期历史承诺，不判断破线。"
    return {
        "pending": "调度任务已成功，基线实例尚未完成。请稍后重新查询，暂不判断破线。",
        "disabled": "智能基线已停用，不判断破线。",
        "not_linked": "未关联智能基线。",
        "cycle_mismatch": "没有匹配该周期的承诺时间。",
        "unavailable": "无法读取智能基线，保留调度结果。",
    }.get(state, "未确认承诺适用范围，不判断破线。")


def _trace(data):
    target = data["target"]
    header = [
        f"任务 {target['task_name']} · {target['task_type']} · {target['status']}",
        f"工作空间 {data['workspace_id']} · {data['environment']} · 业务日 {target['biz_date']} · 实例 {target['dw_instance_id']}",
    ]
    row = next(x for x in data["nodes"] if x["dw_instance_id"] == target["dw_instance_id"])
    c = data["coverage"]
    header.append(
        f"业务上游 {c['business_upstream_count']} 个，业务下游 {c['business_downstream_count']} 个。"
        f"已排除 {c['virtual_roots_excluded']} 个虚拟根。"
    )
    for event, key, metric in [
        ("定时触发", "trigger_at", None),
        ("进入队列", "waiting_resource_at", "dispatch_gap_sec"),
        ("开始执行", "started_at", "resource_queue_sec"),
        ("执行结束", "finished_at", "exec_sec"),
    ]:
        stamp = (row[key] or "").replace("T", " ")[:19] or "未知"
        header.append(f"{stamp}  {event}  " + (_number(row[metric]) if metric else ""))
    if row["trigger_to_finish_sec"] is not None:
        header.append(
            f"触发至完成 {_number(row['trigger_to_finish_sec'])}，其中资源组排队 {_number(row['resource_queue_sec'])}。"
        )
    if len(data["nodes"]) > 1:
        header.append("\n调度实例        节点 / 状态 / 排队 / 执行 / 直接上游实例")
        for r in data["nodes"]:
            upstream = "、".join(a for a, b in data["edges"] if b == r["dw_instance_id"]) or "—"
            header.append(
                f"{r['dw_instance_id']}  {r['task_name']} / {r['status']} / "
                f"{_number(r['resource_queue_sec'])} / {_number(r['exec_sec'])} / {upstream}"
            )
    return header


def _escape(text, markdown):
    if not markdown:
        return text
    # Names and service diagnostics in snapshots may contain HTML or links.
    text = " ".join(text.splitlines()).strip()
    return re.sub(r"([\\|*_~\x60\[\]!#])", r"\\\1", html.escape(text, quote=False))


def _heading(title, markdown):
    return ["", ("## " if markdown else "") + title, ""]


def _table(headers, rows, markdown):
    def row(values):
        if not markdown:
            return "  ".join(values)
        return "| " + " | ".join(_escape(x, True) for x in values) + " |"

    lines = [row(headers)]
    if markdown:
        lines.append(row(["---"] * len(headers)))
    return lines + [row(values) for values in rows]


def _stamp(value):
    return value[5:19].replace("T", " ") if value else "未知"


def _advice(d, markdown):
    if d["outcome"] != "dag":
        return []
    lines = []
    moves = d["schedule_scenarios"]
    if moves:
        feasible = [m for m in moves if m["margin_sec"] >= 0]
        gate = _stamp(d["current"]["trigger_at"])
        lines.append(f"末端定时 {gate} 已晚于承诺。优先核对定时设置和上游就绪时间。")
        if feasible:
            move = feasible[-1]
            lines.append(
                f"仅将末端定时提前至 {_stamp(move['trigger_at'])}，按当期耗时预计 "
                f"{_stamp(move['finished_at'])} 完成，余量 {_number(move['margin_sec'])}。"
            )
        else:
            lines.append("按当期上游和末端耗时，所列定时调整均无法按时完成。")
    saving = d["combined_net_saving_sec"]
    if not saving:
        lines.append("按两期可比耗时恢复候选节点，未发现能使目标提前完成的组合。")
        return lines
    names = {item["task_id"]: item["task_name"] for item in d["candidates"]}
    best = next((s for s in d["scenarios"] if s["task_ids"] == d["minimal_task_ids"]), None)
    if not best:
        lines.append("联合优化预计可提前 " + _number(saving) + "。")
        return lines
    tasks = _escape("、".join(names[i] for i in best["task_ids"]), markdown)
    margin = best["margin_sec"]
    result = ""
    if margin is not None:
        result = f"，仍超时 {_number(-margin)}" if margin < 0 else f"，余量 {_number(margin)}"
    lines.append(
        f"本次试算最多可提前 {_number(saving)}，至少需优化 {tasks}。"
        f"预计 {_stamp(best['finished_at'])} 完成{result}。"
    )
    return lines


def _trials(d, markdown):
    lines = []
    if d["schedule_scenarios"]:
        lines.extend(_heading("只调整末端定时", markdown))
        lines += [
            "保留当期上游、调度、排队及执行耗时。上游全部就绪且定时已到后，末端才能开始调度。"
            "以下试算独立于节点优化，未修改任务。",
            "",
        ]
        lines += _table(
            ["末端定时", "预计完成", "承诺余量"],
            [
                [
                    _stamp(row["trigger_at"]),
                    _stamp(row["finished_at"]),
                    _number(row["margin_sec"], True),
                ]
                for row in d["schedule_scenarios"]
            ],
            markdown,
        )
    if not d["candidates"]:
        return lines
    lines.extend(_heading("候选节点与末端收益", markdown))
    lines += [
        "调度和资源排队合计后与参照期比较，执行单独比较。只恢复增加的部分，保留已有改善。"
        "定时变化另计，并行分支汇合后再算末端收益，不能直接相加。",
        "",
    ]
    lines += _table(
        [
            "节点",
            "调度及排队可省",
            "执行可省",
            "恢复定时可省",
            "单点可省",
            "目标净提前",
            "并行约束",
        ],
        [
            [
                c["task_name"],
                _number(c["wait_saving_sec"]),
                _number(c["exec_saving_sec"]),
                _number(c["trigger_shift_saving_sec"]),
                _number(c["raw_saving_sec"]),
                _number(c["terminal_net_saving_sec"]),
                c.get("competing_task") or "—",
            ]
            for c in d["candidates"]
        ],
        markdown,
    )
    if d["scenarios"]:
        names = {c["task_id"]: c["task_name"] for c in d["candidates"]}
        lines.extend(_heading("节点组合试算", markdown))
        lines += _table(
            ["恢复节点", "末端上游就绪", "预计完成", "目标净提前", "承诺余量"],
            [
                [
                    "、".join(names[i] for i in row["task_ids"]) or "当期实测",
                    _stamp(row["upstream_ready_at"]),
                    _stamp(row["finished_at"]),
                    _number(row["net_saving_sec"]),
                    _number(row["margin_sec"], True),
                ]
                for row in d["scenarios"]
            ],
            markdown,
        )
    return lines


def _comparison(d, markdown=False):
    cur, ref = d["current"], d["reference"]
    lines = _heading("基线结算与建议", markdown)
    lines.append(_sla(d["sla"]))
    advice = _advice(d, markdown)
    if advice:
        lines.append("")
        lines.extend(("- " if markdown else "") + item for item in advice)
    lines.extend(_heading("两期调度与完成时间", markdown))
    details = []
    if cur["instance_id"]:
        details.append(f"MaxCompute  {cur['project']} / {cur['instance_id']}")
    details.append(
        f"DataWorks  {cur['task_name']} · 当期 {cur['biz_date']} · 实例 {cur['dw_instance_id']}"
    )
    if ref:
        selection = d["selection"]
        how = {
            "explicit_files": "离线快照",
            "explicit_biz_date": "指定业务日",
            "observed_unfinished": "仅找到未成功的参照实例",
            "explicit_dw_instance": "指定实例",
        }.get(selection, "自动选择同任务同周期成功实例")
        details.append(f"参照期 {ref['biz_date']} · 实例 {ref['dw_instance_id']} · {how}")
    if d["finish_drift_sec"] is not None:
        if ref["trigger_at"] and cur["trigger_at"]:
            details.append(
                f"定时触发 {ref['trigger_at'][11:19]} → {cur['trigger_at'][11:19]}。"
                "完成时刻按各自业务日对齐，时刻变化不等同于优化收益。"
            )
        diff = d["finish_drift_sec"]
        text = ("晚 " if diff > 0 else "早 ") + _number(abs(diff)) if diff else "持平"
        details.append(
            f"完成时刻 {ref['finished_at'][11:19]} → {cur['finished_at'][11:19]}，当期比参照期{text}。"
        )
    elif d["flow_span_drift_sec"] is not None:
        details.append(
            f"流程历时 {_number(ref['flow_span_sec'])} → {_number(cur['flow_span_sec'])}，"
            f"{_delta(d['flow_span_drift_sec'])}。"
        )
    lines.extend(("- " if markdown else "") + _escape(line, markdown) for line in details)
    lines.append("")
    if d["outcome"] == "inconclusive":
        reason = d["reason"]
        why = {
            "ambiguous_alignment": "任务标识无效或不唯一，无法逐节点配对",
            "no_reference": "未找到可用参照期",
            "ambiguous_reference": "参照实例不唯一，请指定实例",
            "partial_graph": "依赖图采集不完整",
            "topology_changed": "两期依赖发生变化",
            "non_executing_cycle": "存在空跑或非执行周期",
            "reference_unfinished": "参照期尚未成功完成",
            "current_unfinished": "当期尚未成功完成",
            "cyclic_dependencies": "依赖图存在环",
            "inconsistent_timing": "节点时间顺序异常，请检查定时是否在执行后被修改",
        }.get(reason, reason)
        lines.append(f"{why}（{reason}）。未计算节点归因和优化收益。")
        if ref:
            lines.append(
                f"独立观测历时  参照期 {_number(ref['flow_span_sec'])}，当期 {_number(cur['flow_span_sec'])}。"
            )
        return lines
    target = next(s for s in d["stages"] if s["current_dw_instance_id"] == cur["dw_instance_id"])
    parts = [
        ("上游就绪", "upstream_ready_offset_sec"),
        ("定时等待", "trigger_gate_sec"),
        ("调度间隔", "dispatch_gap_sec"),
        ("资源排队", "queue_sec"),
        ("节点执行", "exec_sec"),
    ]
    changes = [(label, target[k]["delta"]) for label, k in parts if k in target]
    observed = (
        d["finish_drift_sec"] if d["finish_drift_sec"] is not None else d["flow_span_drift_sec"]
    )
    # Only display the decomposition if every contributing term was observed.
    if (
        observed is not None
        and all(v is not None for _, v in changes)
        and round(sum(v for _, v in changes), 3) == observed
    ):
        lines.append(
            ("目标完成时刻变化  " if d["finish_drift_sec"] is not None else "流程历时变化  ")
            + "，".join(label + " " + _number(v, True) for label, v in changes)
        )
    if d["outcome"] == "single_node":
        lines.append("单节点对比，不估算整条链路的优化收益。")
    else:
        for role, title in (("reference", "参照关键路径"), ("current", "当期关键路径")):
            path = " → ".join(d["critical_paths"][role])
            lines.append(("- " if markdown else "") + title + "  " + _escape(path, markdown))
        lines.extend(_trials(d, markdown))

    lines.extend(_heading("各节点耗时", markdown))
    lines.append(
        "定时已到而上游未齐，计为等上游。上游已齐而定时未到，计为等定时。触发至完成不含触发前的等待。"
    )
    for stage in d["stages"]:
        title = f"{stage['task_name']} · {stage['task_type']} · {stage['current_dw_instance_id']}"
        if stage["on_critical_path"] and d["outcome"] == "dag":
            title += " · 当期关键路径"
        lines += ["", ("### " if markdown else "") + _escape(title, markdown), ""]
        rows = []
        for key, label in [
            ("upstream_wait_sec", "等上游"),
            ("trigger_gate_sec", "等定时"),
            ("dispatch_gap_sec", "调度间隔"),
            ("queue_sec", "资源排队"),
            ("exec_sec", "节点执行"),
            ("trigger_to_finish_sec", "触发至完成"),
        ]:
            item = stage[key]
            if (
                key in ("upstream_wait_sec", "trigger_gate_sec", "trigger_to_finish_sec")
                and item["current"] is None
                and item["reference"] is None
            ):
                continue
            rows.append(
                [
                    label,
                    _number(item["reference"]),
                    _number(item["current"]),
                    _number(item["delta"], True),
                ]
            )
        lines.extend(_table(["阶段", "参照期", "当期", "变化"], rows, markdown))
    return lines


def summary(result, markdown=False):
    d = result.data
    if d.get("reason") == "no_dw_anchor":
        return "作业来源中没有可用的 DataWorks 调度实例标识。未执行调度对比。"
    if "scope" in d:
        lines = _trace(d) + [_sla(d["sla"])]
    else:
        lines = _comparison(d, markdown)
    footer = []
    if "vs_current_config_sec" in d["sla"]:
        footer.append("完成时刻相对当前配置 " + _number(d["sla"]["vs_current_config_sec"], True))
    for error in result.metadata.get("partial_errors", []):
        footer.append(
            f"警告  {error.get('action')}  {error.get('sourceCode', error['code'])}  "
            f"{error.get('sourceMessage', error['message'])}  RequestId {error.get('requestId') or '—'}"
        )
    if result.agent_hints:
        footer.extend(result.agent_hints.warnings)
    if d.get("artifacts"):
        footer.append("报告文件  " + "  ".join(d["artifacts"]))
    if footer:
        lines.append("")
        lines.extend(_escape(line, markdown) for line in footer)
    return "\n".join(lines)


def publish_report(path, result, chart):
    files = {}
    if chart:
        from .instance_svg import baseline_dag_chart
        from .instance_timeline import build_baseline_dag_chart_spec

        rendered = baseline_dag_chart(build_baseline_dag_chart_spec(**chart))
        if rendered:
            files["timeline.svg"] = rendered[1]
        else:
            result.agent_hints.warnings.append(
                "Timeline exceeded rendering limits. See the comparison table."
            )
    result.data["artifacts"] = ["report.md", "comparison.json", *files]
    body = "# DataWorks 调度对比\n" + summary(result, markdown=True) + "\n"
    if files:
        body += "\n![跨期时间轴](timeline.svg)\n"
    files["report.md"] = body.encode()
    files["comparison.json"] = (
        json.dumps(result.to_dict(), ensure_ascii=False, indent=2) + "\n"
    ).encode()
    dest = Path(path).expanduser()
    try:
        dest.mkdir(mode=0o700)
        directory = open_private_directory(dest, create=False)
        try:
            for name, contents in files.items():
                fd = open_private_file_at(directory, name, os.O_WRONLY | os.O_EXCL, create=True)
                with os.fdopen(fd, "wb") as f:
                    f.write(contents)
        finally:
            close_private_directory(directory)
    except OSError as exc:
        raise ValidationError(
            "Cannot write report. Choose a new directory in a writable location."
        ) from exc


def emit_timeline(result, chart, args, stdout, *, cwd):
    if getattr(args, "report_dir", None):
        publish_report(Path(cwd) / Path(args.report_dir).expanduser(), result, chart)
    if args.json or getattr(args, "format", None):
        _emit_envelope(result, args=args, stdout=stdout, default_format="json")
    else:
        stdout.write(summary(result) + "\n")
