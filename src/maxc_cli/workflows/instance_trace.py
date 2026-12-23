"""Bounded DataWorks instance reads. Keep raw logs and job definitions out of snapshots."""

from __future__ import annotations

import datetime as dt
import json
import re
import time
import xml.etree.ElementTree as ET
from collections import deque
from urllib.parse import parse_qs, urlsplit

from ..auth.providers import resolve_auth_connection
from ..backends.dataworks import DataWorksOpenAPI
from ..exceptions import BackendConnectionError, MaxCError, PermissionDeniedError, ValidationError
from ..models import AgentHints, Envelope
from .dataworks import _bizdate
from .instance_graph import DAY, SHANGHAI_TZ, FlowGraph, TaskNode, format_bizdate_ms, timestamp
from .instance_snapshot import load_snapshot, resolve_cycle_sla, snapshot, validate_destination

MAX_NODES = 250
INSTANCE = r"[a-zA-Z0-9_-]{1,128}"


def _positive(value):
    return int(value) if re.fullmatch(r"[1-9][0-9]{0,17}", str(value)) else None


def _node(row):
    if not isinstance(row, dict):
        raise BackendConnectionError("Invalid DataWorks instance.")
    iid, workspace, day = map(_positive, (row.get("Id"), row.get("ProjectId"), row.get("Bizdate")))
    if not iid or not workspace or not day or day >= 253402214400000 or not row.get("Status"):
        raise BackendConnectionError(
            "Missing DataWorks instance, workspace, status or business date."
        )

    def clock(key):
        value = _positive(row.get(key))
        return value if value and value < 253402214400000 else None

    def text(key):
        return re.sub(r"[\x00-\x1f\x7f-\x9f]", "", str(row.get(key) or ""))[:256]

    return TaskNode(
        instance_id=iid,
        project_id=workspace,
        task_id=_positive(row.get("TaskId")) or -1,
        task_name=text("TaskName"),
        task_type=text("TaskType"),
        status=text("Status"),
        bizdate_ms=day,
        environment=text("ProjectEnv") or text("EnvType"),
        workflow_instance_type=text("WorkflowInstanceType"),
        recurrence=text("TriggerRecurrence"),
        period_number=_positive(row.get("PeriodNumber")) or 0,
        run_number=_positive(row.get("RunNumber")) or 0,
        trigger_time_ms=clock("TriggerTime"),
        waiting_trigger_time_ms=clock("WaitingTriggerTime"),
        waiting_resource_time_ms=clock("WaitingResourceTime"),
        started_time_ms=clock("StartedTime"),
        finished_time_ms=clock("FinishedTime"),
        description=text("Description"),
        baseline_id=_positive(row.get("BaselineId")),
    )


def _source_anchor(raw):
    """Only trust structured task settings, never look for IDs in SQL/comments."""
    if b"<!DOCTYPE" in raw.upper():
        raise ValidationError("Unexpected document type in job XML.")
    try:
        root = ET.fromstring(raw)
    except ET.ParseError as exc:
        raise BackendConnectionError("Invalid job source XML.") from exc
    found = {}
    keys = {"SKYNET_TASKID", "SKYNET_ID", "SKYNET_BIZDATE"}

    def add(name, value):
        if name in keys and value is not None:
            v = str(value).strip()
            if found.setdefault(name, v) != v:
                raise ValidationError("Ambiguous DataWorks metadata in job source.")

    for el in root.iter():
        tag = el.tag.split("}")[-1]
        add(tag, el.text)
        if tag == "Property":
            parts = {child.tag.split("}")[-1]: child.text for child in el}
            add(parts.get("Name"), parts.get("Value"))
        if tag in {"Value", "Config", "Settings"} and el.text and el.text.strip().startswith("{"):
            try:
                settings = json.loads(el.text)
            except (ValueError, RecursionError):
                continue
            if isinstance(settings, dict):
                for k in keys:
                    add(k, settings.get(k))
    return found


def _linked_job(log):
    pairs = set()
    for raw in re.findall(r"https?://[^\s<>\"']+", log):
        try:
            url = urlsplit(raw)
            if not (url.hostname or "").endswith(
                (".aliyun.com", ".aliyuncs.com")
            ):
                continue
            params = parse_qs(url.query, max_num_fields=64)
            if len(params.get("p", [])) == len(params.get("i", [])) == 1:
                project, instance = params["p"][0], params["i"][0]
                if re.fullmatch(r"[a-zA-Z_]\w{0,127}", project) and re.fullmatch(
                    INSTANCE, instance
                ):
                    pairs.add((project, instance))
        except ValueError:
            continue
    if len(pairs) == 1:
        return pairs.pop()
    return None, None


class Reader:
    def __init__(self, app):
        self.connection = resolve_auth_connection(
            app.config, cache=app._lazy_cache, require_project=False
        )
        self.internal = app.config.mode == "internal"
        self.region = self.connection.region_name
        self.sources = []
        self.warnings = []
        self.partial = []
        self.cache = {}
        self.last = 0.0
        self.retries = 0

    def call(self, action, **params):
        api = DataWorksOpenAPI(self.connection, internal=self.internal, action=action)
        time.sleep(max(0, self.last + 1 / 3 - time.monotonic()))
        self.last = time.monotonic()
        try:
            try:
                payload, source = api.read(action, params)
            except BackendConnectionError as exc:
                if (exc.context or {}).get("sourceCode") not in {
                    "Throttling.User",
                    "Throttling.Api",
                }:
                    raise
                self.retries += 1
                time.sleep(1)
                self.last = time.monotonic()
                payload, source = api.read(action, params)
        except MaxCError as exc:
            exc.context = {
                "provider": "DataWorks",
                "action": action,
                "region": self.region,
                **(exc.context or {}),
            }
            if isinstance(exc, PermissionDeniedError):
                exc.suggestion = (
                    "Check the active identity, DataWorks region, workspace visibility and access to "
                    + action
                    + "."
                )
            raise
        self.sources.append(
            {
                "action": action,
                "requestId": source.get("requestId"),
                "version": source.get("version"),
            }
        )
        return payload

    def get(self, iid):
        if iid not in self.cache:
            node = _node(self.call("GetTaskInstance", Id=iid).get("TaskInstance"))
            if node.instance_id != iid:
                raise BackendConnectionError("DataWorks returned a different instance.")
            self.cache[iid] = node
        return self.cache[iid]

    def pages(self, action, **params):
        field = action[4:]
        for page in range(1, 7):
            result = self.call(action, **params, PageNumber=page, PageSize=50)
            data = result.get("PagingInfo")
            if not isinstance(data, dict):
                raise BackendConnectionError("Missing DataWorks page.")
            rows = data.get(field) or data.get("TaskInstances") or []
            total = data.get("TotalCount")
            if (
                not isinstance(rows, list)
                or len(rows) > 50
                or not str(total).isdigit()
                or str(data.get("PageNumber", page)) != str(page)
                or str(data.get("PageSize", 50)) != "50"
            ):
                raise BackendConnectionError("Invalid DataWorks instance page.")
            for item in rows:
                yield _node(item.get("TaskInstance", item) if isinstance(item, dict) else None)
            if (page - 1) * 50 + len(rows) > int(total):
                raise BackendConnectionError("Inconsistent DataWorks page total.")
            if (page - 1) * 50 + len(rows) == int(total):
                return
            if len(rows) < 50:
                break
        raise BackendConnectionError("DataWorks instance list is incomplete.")

    def reference(self, anchor, ref_id, ref_date):
        if ref_id:
            return self.get(ref_id), "explicit_dw_instance"
        if anchor.task_id <= 0 or anchor.period_number <= 0:
            return None, "ambiguous_alignment"
        dates = (
            [_bizdate(ref_date)]
            if ref_date
            else [anchor.bizdate_ms - d * DAY for d in (1, 7, 2, 3, 4, 5, 6)]
        )
        unfinished = None
        for day in dates:
            query = dict(ProjectId=anchor.project_id, TaskId=anchor.task_id, Bizdate=day)
            if anchor.environment:
                query["EnvType" if self.internal else "ProjectEnv"] = anchor.environment
            rows = self.pages("ListTaskInstances", **query)
            matches = [
                n
                for n in rows
                if n.task_id == anchor.task_id
                and n.bizdate_ms == day
                and n.project_id == anchor.project_id
                and n.environment == anchor.environment
                and n.period_number == anchor.period_number
                and n.workflow_instance_type == anchor.workflow_instance_type
                and n.instance_id != anchor.instance_id
            ]
            choices = {
                n.instance_id
                for n in matches
                if ref_date
                or (
                    n.status == "Success"
                    and n.recurrence not in {"RealtimeDeprecated", "Empty", "Skip"}
                )
            }
            if (
                not choices
                and len(matches) == 1
                and not unfinished
                and matches[0].status != "Success"
            ):
                unfinished = matches[0].instance_id
            if len(choices) > 1:
                self.warnings.append(
                    "Multiple reference instances: " + ", ".join(map(str, sorted(choices)))
                )
                return None, "ambiguous_reference"
            if choices:
                node = self.get(choices.pop())
                if node.bizdate_ms != day:
                    raise BackendConnectionError("DataWorks returned a different business date.")
                return (
                    node,
                    "explicit_biz_date"
                    if ref_date
                    else f"auto_t_minus_{(anchor.bizdate_ms - day) // DAY}",
                )
        if unfinished:
            return self.get(unfinished), "observed_unfinished"
        return None, "no_reference"

    def collect(self, anchor):
        graph = FlowGraph(anchor.instance_id)
        graph.add_node(anchor)
        for upstream, limit in ((True, 15), (False, 4)):
            todo = deque([(anchor, 0)])
            seen = set()
            action = "ListUpstreamTaskInstances" if upstream else "ListDownstreamTaskInstances"
            while todo:
                node, depth = todo.popleft()
                if node.instance_id in seen:
                    continue
                seen.add(node.instance_id)
                if depth >= limit:
                    graph.hit_depth_cap = True
                    continue
                adjacent = list(self.pages(action, Id=node.instance_id))
                latest = 0
                if upstream:
                    adjacent.sort(
                        key=lambda x: (x.finished_time_ms or 0, x.instance_id), reverse=True
                    )
                    latest = max(
                        (x.finished_time_ms or 0 for x in adjacent if not x.is_virtual_root),
                        default=0,
                    )
                for other in adjacent:
                    if other.is_virtual_root:
                        graph.virtual_root_count += 1
                        continue
                    if (
                        node.task_id > 0
                        and other.task_id == node.task_id
                        and node.project_id == other.project_id
                        and node.bizdate_ms != other.bizdate_ms
                    ):
                        graph.truncated_self_dep_count += 1
                        continue
                    a, b = (other, node) if upstream else (node, other)
                    if other.instance_id not in graph.nodes:
                        if len(graph.nodes) >= MAX_NODES:
                            graph.hit_node_cap = True
                            return graph
                        graph.add_node(other)
                    other = graph.nodes[other.instance_id]
                    graph.add_edge(a.instance_id, b.instance_id)
                    # Keep a cold predecessor as a join constraint even if we skip its ancestors.
                    if (
                        upstream
                        and latest
                        and other.finished_time_ms
                        and latest - other.finished_time_ms > 900000
                        and other.instance_id not in seen
                        and other is a
                    ):
                        other.pruned_by_slack = True
                        graph.pruned_branch_count += 1
                        continue
                    if other.pruned_by_slack:
                        graph.pruned_branch_count -= 1
                        other.pruned_by_slack = False
                    todo.append((other, depth + 1))
        # Dependency pages often omit the time at which resource queueing began.
        for iid, node in graph.nodes.items():
            if (
                node.started_time_ms
                and not node.waiting_resource_time_ms
                and not node.pruned_by_slack
            ):
                detail = self.get(iid)
                if (
                    node.task_id,
                    node.project_id,
                    node.bizdate_ms,
                    node.run_number,
                    node.status,
                ) != (
                    detail.task_id,
                    detail.project_id,
                    detail.bizdate_ms,
                    detail.run_number,
                    detail.status,
                ):
                    raise BackendConnectionError(
                        "Task instance changed while tracing. Retry with a fresh snapshot."
                    )
                graph.nodes[iid] = detail
        return graph

    def optional(self, action, **params):
        try:
            return self.call(action, **params)
        except MaxCError as exc:
            self.partial.append(
                {"code": exc.error_code, "message": exc.message, **(exc.context or {})}
            )
            self.warnings.append(f"{action}: {exc.error_code}")
            return {}

    def sla(self, node):
        info = dict(state="not_linked", breached=None, overdue_sec=None, configured_time=None)
        if not node.baseline_id:
            return info
        info["baseline_id"] = str(node.baseline_id)
        row = self.optional(
            "GetBaseline", ProjectId=node.project_id, BaselineId=node.baseline_id
        ).get("Data")
        if (
            not isinstance(row, dict)
            or _positive(row.get("BaselineId")) != node.baseline_id
            or _positive(row.get("ProjectId")) != node.project_id
        ):
            return dict(info, state="unavailable")
        settings = row.get("OverTimeSettings") or row.get("OvertimeSettings") or []
        times = [
            x.get("Time")
            for x in settings
            if isinstance(x, dict) and _positive(x.get("Cycle")) == node.period_number
        ]
        if len(times) == 1 and re.fullmatch(r"(?:[0-3]?\d|4[0-7]):[0-5]\d", str(times[0])):
            info["configured_time"] = times[0]
        if row.get("Enabled") is False:
            return dict(info, state="disabled")
        if row.get("Enabled") is not True or node.task_id not in [
            _positive(x) for x in row.get("NodeIds") or []
        ]:
            return dict(info, state="unverified")
        if not info["configured_time"] or node.period_number <= 0:
            return dict(info, state="cycle_mismatch")
        info["state"] = "current_config"
        if (
            node.workflow_instance_type != "Normal"
            or node.environment != "Prod"
            or node.status != "Success"
        ):
            return info
        # Never classify a historical cycle by comparing against mutable settings.
        actual = self.optional(
            "GetBaselineStatus",
            BaselineId=node.baseline_id,
            Bizdate=format_bizdate_ms(node.bizdate_ms) + "T00:00:00+0800",
            InGroupId=node.period_number,
        ).get("Data")
        if not isinstance(actual, dict):
            return info
        last = actual.get("LastInstance")
        if not isinstance(last, dict) or _positive(actual.get("Bizdate")) != node.bizdate_ms:
            return info

        def clock(field):
            value = _positive(actual.get(field))
            return timestamp(value) if value and value < 253402214400000 else None

        evidence = dict(
            baseline_id=str(actual.get("BaselineId")),
            workspace_id=str(actual.get("ProjectId")),
            period_number=_positive(actual.get("InGroupId")),
            biz_date=format_bizdate_ms(node.bizdate_ms),
            task_id=str(last.get("NodeId")),
            dw_instance_id=str(last.get("InstanceId")),
            status=actual.get("Status"),
            finish_status=actual.get("FinishStatus"),
            committed_at=clock("SlaTime"),
            finished_at=clock("FinishTime"),
        )
        return resolve_cycle_sla(node, info, evidence) or info

    def link(self, node):
        if not node.mc_instance and node.task_type in {"ODPS_SQL", "ODPS_SCRIPT"}:
            log = self.optional("GetTaskInstanceLog", Id=node.instance_id).get("TaskInstanceLog")
            if isinstance(log, str):
                node.mc_project, node.mc_instance = _linked_job(log)


def timeline(
    app,
    command,
    *,
    instance_id=None,
    from_job=None,
    project=None,
    current_file=None,
    reference_file=None,
    reference_id=None,
    reference_date=None,
    report_dir=None,
):

    comparing = command == "dataworks.instance.compare"
    offline = current_file is not None
    if (
        offline != (reference_file is not None)
        or (from_job is None) != (project is None)
        or (
            offline
            and any(v is not None for v in (instance_id, from_job, reference_date, reference_id))
        )
    ):
        raise ValidationError(
            "Supply --from-job with --project, or --instance-id, or both offline files."
        )
    if reference_id and instance_id == reference_id:
        raise ValidationError("Choose a different reference instance.")
    if reference_date is not None:
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", reference_date):
            raise ValidationError("Use YYYY-MM-DD for --reference-biz-date.")
        if _bizdate(reference_date) <= 0:
            raise ValidationError("Choose a valid DataWorks business date.")
    if report_dir is not None:
        validate_destination(app.cwd, report_dir)

    warnings = []
    meta = dict(
        entry="files" if offline else ("from_job" if from_job else "instance_id"),
        time_zone="Asia/Shanghai",
        network_used=not offline,
    )
    chart = None
    reader = None
    if offline:
        cur, sla, region = load_snapshot(app.cwd, current_file)
        ref, _, other = load_snapshot(app.cwd, reference_file)
        if not region or region != other:
            raise ValidationError("The two snapshots must belong to the same DataWorks region.")
        meta["region"] = region
        selection = "explicit_files"
    else:
        if from_job is not None:
            if not re.fullmatch(INSTANCE, from_job) or not re.fullmatch(
                r"[a-zA-Z_][a-zA-Z0-9_]{0,127}", project
            ):
                raise ValidationError("Use the original MaxCompute project and instance ID.")
            raw, source = app.job_logview_detail_attachment(project, from_job, "source-xml")
            fields = _source_anchor(raw)
            instance_id = _positive(fields.get("SKYNET_TASKID"))
            meta.update(resolved_by="SKYNET_TASKID", source_request_id=source.get("requestId"))
            if not instance_id:
                data = dict(
                    target=dict(project=project, instance_id=from_job), reason="no_dw_anchor"
                )
                if comparing:
                    data.update(
                        outcome="inconclusive",
                        combined_net_saving_sec=None,
                        candidates=[],
                        minimal_task_ids=[],
                        scenarios=[],
                        schedule_scenarios=[],
                    )
                else:
                    data.update(scope="unlinked")
                return Envelope(
                    command,
                    "success",
                    data,
                    meta,
                    agent_hints=AgentHints(
                        warnings=["MaxCompute source contains no DataWorks instance ID."]
                    ),
                ), None
        reader = Reader(app)
        warnings = reader.warnings
        anchor = reader.get(instance_id)
        if from_job:
            task = _positive(fields.get("SKYNET_ID"))
            day = fields.get("SKYNET_BIZDATE")
            if (task and task != anchor.task_id) or (
                day
                and day.replace("-", "") != format_bizdate_ms(anchor.bizdate_ms).replace("-", "")
            ):
                raise ValidationError("DataWorks and MaxCompute source metadata disagree.")
            anchor.mc_project, anchor.mc_instance = project, from_job
        cur = reader.collect(anchor)
        sla = reader.sla(anchor)
        if comparing:
            match, selection = reader.reference(anchor, reference_id, reference_date)
            ref = reader.collect(match) if match else None
        meta.update(region=reader.region, sources=reader.sources, partial_errors=reader.partial)
    if comparing:
        from .instance_compare import compare_graphs

        data, chart = compare_graphs(cur, ref, selection, sla, warnings)
        for item in data["candidates"]:
            if item["task_type"] not in {"ODPS_SQL", "ODPS_SCRIPT"} or item["exec_delta_sec"] <= 0:
                item["drilldown"] = "timing_only"
                continue
            for role, g in (("current", cur), ("reference", ref)):
                n = g.nodes[int(item[role + "_dw_instance_id"])]
                if reader:
                    reader.link(n)
                    item[role] = {"project": n.mc_project, "instance_id": n.mc_instance}
            item["drilldown"] = "timing_only"
            if item["current"]["instance_id"]:
                item["drilldown"] = (
                    "dual_instance" if item["reference"]["instance_id"] else "current_only"
                )
            if reader and item["drilldown"] != "dual_instance":
                warnings.append(
                    "No verified SQL pair in the two task logs for task " + item["task_id"] + "."
                )
    else:
        data = snapshot(cur, sla)
        if data["coverage"]["truncated"] or data["coverage"]["cyclic"]:
            warnings.append("Incomplete dependency graph. See coverage.")
    if reader:
        meta["retries"] = reader.retries
    meta["observed_at"] = dt.datetime.now(SHANGHAI_TZ).isoformat(timespec="seconds")
    return Envelope(
        command, "success", data, meta, agent_hints=AgentHints(warnings=warnings)
    ), chart
