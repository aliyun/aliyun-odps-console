"""Read-only job, capacity, and billing operations."""

import json
import math
import os
import re
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, time, timezone
from hashlib import sha256
from itertools import islice
from urllib.parse import quote

from ..backends.actiontrail import audit_window, instant, read_project_events
from ..backends.fe.errors import translate_odps_error
from ..backends.fe.resources import sql_principal
from ..backends.pop.diagnosis import read_sql_job_diagnosis
from ..contracts.pagination import (
    collection_cursor,
    collection_offset,
    source_continuation,
    source_cursor,
    source_token,
)
from ..contracts.timezones import configured_timezone, localize, timezone_from_name
from ..exceptions import (
    BackendConnectionError,
    FeatureUnavailableError,
    MaxCError,
    NotFoundError,
    PermissionDeniedError,
    ValidationError,
)
from . import job_observation
from .job_anomaly import list_anomalies
from .job_diagnosis import normalize_scene_results
from .operation_details import SOURCES as DETAIL_SOURCES
from .operation_details import (
    read_agent_schedule,
    read_details,
    read_metering,
    read_sql_ai_tuning,
    read_storage_trend,
    read_tunnel_detail,
    read_tunnel_quotas,
)
from .operation_sources import _LOGVIEW_LIMIT, OperationSources
from .permission_batch import permission_evidence, read_permission_batch
from .quota_ha_restore import plan_quota_ha_restore
from .storage_rank import rank_project_storage

JOB_METRICS = {
    "job_count": ("num", "total"), "cpu_usage": ("cpu", "total"),
    "memory_usage": ("memory", "total"), "input_bytes": ("inputBytes", "total"),
    **{f"duration_{kind}": ("runningTime", kind) for kind in ("avg", "p50", "p90", "p95", "p99")},
}
JOB_STATUSES = ("submitted", "running", "terminated", "failed", "cancelled")
JOB_PAGE_SECONDS = 7 * 86400
JOB_SORT_METRICS = {"cpu": "cuUsage", "memory": "memoryUsage", "input_bytes": "inputBytes", "duration": "runningTime"}
TUNNEL_METRICS = {"slot_usage", "slot_max", "throughput", "throughput_speed", "request"}
AUDIT_DIMENSIONS = ("users", "roles", "trusted", "privilegedRoleMembers", "tenantRoles")
PRIVILEGED_PROJECT_ROLES = {"admin", "super_administrator", "grant", "role_project_admin"}
LOGVIEW_HISTORY_FIELDS = {
    "execution-history": ("name", "status", "startTime", "endTime"),
    "substatus-history": ("code", "description", "startTime"),
    "operation-history": ("description", "time", "yunAccount", "nickName"),
}
LOGVIEW_DETAILS_SECTIONS = frozenset(LOGVIEW_HISTORY_FIELDS) | {"job-graph"}
JOB_EVIDENCE_SECTIONS = LOGVIEW_DETAILS_SECTIONS | {"context", "instance", "timeline", "source-entity", "rules"}
SETTLEMENT_PRODUCT_PAGE = sha256(b"QuerySettleBill:ProductCode").hexdigest()


def fields(value, allowed):
    if not isinstance(value, dict) or set(value) - set(allowed):
        raise ValidationError("The request contains unsupported fields.")
    return value


def short_name(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_-]{0,254}", value):
        raise ValidationError("Use an exact source project, schema or table short name.")
    return value


def source_id(value):
    if not isinstance(value, str) or not value.strip() or len(value) > 256 or any(ord(char) < 32 for char in value):
        raise ValidationError("Use the exact, nonempty identifier returned by the source.")
    return value


def path_id(value):
    value = source_id(value)
    if value != value.strip() or value in {".", ".."} or re.search(r"[/\\?#%\x7f-\x9f]", value):
        raise ValidationError("Use the original resource identifier without URL delimiters.")
    return value


def logview_route(target):
    fields(target, ("project", "instanceId"))
    project = short_name(target.get("project"))
    instance = quote(path_id(target.get("instanceId")), safe="")
    return f"/api/v1/inner/logview/project/{project}/instance/{instance}"


def logview_fields(row, keys):
    return {
        key: value for key in keys
        if type(value := row.get(key)) is int
        or isinstance(value, str) and re.fullmatch(r"[^\x00-\x1f\x7f]{1,256}", value)
    }


def logview_graph(data, limit, provenance):
    if not isinstance(data, dict):
        raise BackendConnectionError("LogView returned an invalid graph object.", context=provenance)
    nodes, edges = data.get("nodes"), data.get("edges")
    if not isinstance(nodes, list) or not isinstance(edges, list):
        return None, False
    if not all(isinstance(item, dict) for item in (*nodes[:limit], *edges[:limit])):
        raise BackendConnectionError("LogView returned a malformed graph node or edge.", context=provenance)
    visible = logview_fields(data, ("id", "name", "status", "startTime", "endTime"))
    visible["nodes"] = []
    for row in nodes[:limit]:
        node = logview_fields(row, ("id", "nodeType"))
        if isinstance(value := row.get("value"), dict):
            node.update(logview_fields(value, ("graphId", "graphName", "startTime", "endTime")))
        visible["nodes"].append(node)
    visible["edges"] = [logview_fields(row, ("fromId", "toId")) for row in edges[:limit]]
    visible.update(nodeCount=len(nodes), edgeCount=len(edges))
    return visible, len(nodes) <= limit and len(edges) <= limit


def quota_internal_name(value):
    return re.fullmatch(r"(?:os|dp)_[A-Za-z0-9_.-]+", value) is not None


def quota_matches(value, nickname, internal):
    return value == nickname or quota_internal_name(value) and value == internal


def quota_ref(value):
    ref = fields(value, ("kind", "name", "parent", "level"))
    if ref.get("kind", "quota") != "quota":
        raise ValidationError("Use an exact Quota reference.")
    result = {"name": path_id(ref.get("name"))}
    if "level" in ref:
        if ref["level"] not in ("primary", "secondary") or (ref["level"] == "primary" and "parent" in ref):
            raise ValidationError("The supplied Quota level conflicts with the selected scope.")
        result["level"] = ref["level"]
    if "parent" in ref:
        parent = fields(ref["parent"], ("kind", "name"))
        if parent.get("kind", "quota") != "quota":
            raise ValidationError("Use an exact parent Quota reference.")
        result["parent"] = {"name": path_id(parent.get("name"))}
    return result


def job_filters(request):
    if "filters" not in request:
        return {}
    filters = dict(fields(request["filters"], ("instanceIds", "status", "jobType")))
    if not filters:
        raise ValidationError("Specify at least one job filter.")
    if "instanceIds" in filters:
        ids = filters["instanceIds"]
        if not isinstance(ids, list) or not 1 <= len(ids) <= 100:
            raise ValidationError("An instance filter must contain 1 to 100 exact IDs.")
        ids = sorted(source_id(item) for item in ids)
        if len(ids) != len(set(ids)):
            raise ValidationError("Instance filters cannot repeat an ID.")
        filters["instanceIds"] = ids
    if "jobType" in filters:
        filters["jobType"] = short_name(filters["jobType"])
    return filters


def fe_quota_parent(quota):
    # FE may encode a root as parent ID "0" and nickname "NONE". Do not
    # treat a real parent named NONE with a nonzero ID as a root.
    parent = {key: object.__getattribute__(quota, "parent_" + key) for key in ("id", "name", "nickname")}
    if parent["id"] in ("0", 0) and not parent["name"] and parent["nickname"] in (None, "", "NONE"):
        return dict.fromkeys(parent)
    return parent


def fe_quota_snapshot(quota, region):
    def field(name):
        return object.__getattribute__(quota, name)

    nickname = field("nickname")
    if not nickname or field("region_id") != region:
        raise BackendConnectionError("The FE returned a Quota outside the requested region.")
    capacity = {name: {"value": value, "unit": "FE_CPU"} for name, value in (
        ("cpu", field("cpu")), ("minCpu", field("min_cpu")), ("adhocCpu", field("adhoc_cpu")),
    ) if value is not None}
    return {
        "ref": {"kind": "quota", "name": nickname}, "kind": "compute", "nickname": nickname,
        "id": field("id"), "name": field("name"), "type": getattr(field("resource_system_type"), "value", None),
        "status": getattr(field("status"), "value", None), "tenantId": field("tenant_id"), "region": region,
        "parent": fe_quota_parent(quota),
        "cluster": field("cluster"), "capacity": capacity,
    }


def parse_window_timestamp(value):
    # Python 3.9 requires a colon in the UTC offset for fromisoformat().
    offset = re.sub(r"([+-]\d{2})(\d{2})$", r"\1:\2", value.replace("Z", "+00:00"))
    return datetime.fromisoformat(offset)


def time_window(value, *, max_days=7):
    spec = fields(value, ("start", "end", "timezone", "interval"))
    try:
        zone = timezone_from_name(spec["timezone"], field="window.timezone") if spec.get("timezone") else None
        instants = [parse_window_timestamp(spec[key]) for key in ("start", "end")]
        if any(value.microsecond for value in instants):
            raise ValueError("whole-second timestamp required")
        if any(value.tzinfo is None for value in instants):
            zone = zone or configured_timezone()
            if zone is None:
                raise ValidationError("Set window.timezone or TIMEZONE for dates and local timestamps without an offset.")
            instants = [localize(value, zone) if value.tzinfo is None else value for value in instants]
        start, end = (int(value.timestamp()) for value in instants)
        date_only = all(re.fullmatch(r"\d{4}-\d{2}-\d{2}", spec[key]) for key in ("start", "end"))
        length = (instants[1].date() - instants[0].date()).days * 86400 if date_only else end - start
        if not (start < end and length > 0 and (max_days is None or length <= max_days * 86400)
                and spec.get("interval", "[start,end)") == "[start,end)"):
            raise ValueError("invalid bounds")
    except (KeyError, ValueError, TypeError, AttributeError, OverflowError) as exc:
        raise ValidationError("Supply a bounded [start,end) window with dates or whole-second ISO timestamps.") from exc
    return start, end


def window_uses_timezone_default(window):
    """Identify windows whose absolute bounds depend on the environment."""
    return not window.get("timezone") and any(
        parse_window_timestamp(window[key]).tzinfo is None
        for key in ("start", "end")
    )


def page(value, *, default=20):
    value = fields(value or {}, ("limit", "cursor"))
    limit = value.get("limit", default)
    token = value.get("cursor")
    if type(limit) is not int or not 1 <= limit <= 100 or token is not None and (
        not isinstance(token, str) or not token or len(token) > 8192
    ):
        raise ValidationError("Use a page size from 1 to 100 and the original continuation cursor.")
    return limit, token


def numbered_page(value, scope, *, default=20):
    limit, token = page(value, default=default)
    bound = [*scope, limit]
    number = collection_offset(token, bound) if token else 1
    return number, limit, bound


def response_list(value, key, limit):
    result = value.get(key)
    if not isinstance(result, list) or len(result) > limit or not all(isinstance(item, dict) for item in result):
        raise BackendConnectionError(f"The source returned an invalid {key} collection.")
    return result


def next_page(result, rows, number, limit, scope):
    total = result.get("totalCount")
    offset = (number - 1) * limit
    if type(total) is not int or total < 0 or rows and offset + len(rows) > total:
        raise BackendConnectionError("The source page count could not be verified.")
    return collection_cursor(number + 1, scope) if rows and offset + len(rows) < total else None


def source_page(data, key, number, limit, binding):
    if data.get("pageNumber") != number or data.get("pageSize") != limit:
        raise BackendConnectionError("The source returned a different page.")
    rows = response_list(data, key, limit)
    return rows, next_page(data, rows, number, limit, binding)


def snapshot_date(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{8}", value):
        raise ValidationError("Use a source snapshot date as yyyyMMdd.")
    try:
        datetime.strptime(value, "%Y%m%d")
    except ValueError as exc:
        raise ValidationError("Use a valid source snapshot date.") from exc
    return value


class OperationWorkflows:
    from .tenant_settings import read_tenant_settings, set_tenant_setting

    def write_ops(self, command, request):
        from .operation_writes import run_ops_write

        return run_ops_write(self, command, request)

    def save_logview(self, project, instance):
        return OperationSources(self).save_logview(project, instance)

    def save_logview_detail(self, project, instance, kind):
        if kind not in ("source-entity", "source-xml", "result", "worker-details"):
            raise ValidationError("Select source-entity, source-xml, result or worker-details.")
        api = OperationSources(self)
        target = {"project": project, "instanceId": instance}
        logview = self._ops_logview_instance(api, target)
        route, parser_type, parser = logview
        attachment_source = {"parserProvenance": parser}
        if kind == "result":
            action = "GetErrorMsg"
            response = api.read(action, f"{route}/errorMsg",
                                query={"h": " ", "extendParams": json.dumps({"parserType": parser_type})})
            value = response.get("data")
            origin = api.provenance(action, response.get("requestId"), service="MaxCompute")
            if not isinstance(value, dict) or not isinstance(value.get("resultStr"), str):
                raise FeatureUnavailableError("LogView did not return an execution result.", context=origin)
            if value.get("copyAndExportEnable") is not True:
                raise PermissionDeniedError("LogView did not enable result export.", context=origin)
        elif kind == "source-entity":
            value, origin = self._ops_logview_source_entity(api, route, parser_type)
            if not any(isinstance(value.get(field), expected) for field, expected in (
                ("sourcexml", str), ("script", str), ("settings", dict),
            )):
                raise FeatureUnavailableError("LogView did not return the requested source entity.", context=origin)
            attachment_source["matrix"] = "sourceEntity"
        elif kind == "worker-details":
            identity = self._ops_instance_evidence(api, target, logview=logview)
            action = "GetMatrixByParserTypeAndId"
            value, origin = api.maxcompute(
                action, f"{route}/type/{parser_type}/matrix/logviewTable",
                query={"h": " ", "version": "detail", "extendParams": json.dumps({"version": "detail"})},
            )
            jobs = value.get("jobs")
            if not isinstance(jobs, list):
                raise FeatureUnavailableError("LogView did not return the worker detail matrix.", context=origin)
            start, end = value.get("startTime"), value.get("endTime")
            if (type(start) is not int or start != identity["instance"].get("startTime")
                    or end is not None and (type(end) is not int or end != 0 and end < start)
                    or identity["instance"].get("endTime", end) != end):
                raise BackendConnectionError("The detail matrix did not match the original instance time bounds.",
                                             context=origin)
            attachment_source.update(matrix="logviewTable", version="detail",
                                     instanceProvenance=identity["provenance"])
        else:
            action = "GetMatrixByParserTypeAndId"
            response = api.read(action, f"{route}/type/{parser_type}/matrix/sourcexml", query={"h": " "})
            origin = api.provenance(action, response.get("requestId"), service="MaxCompute")
            value = response.get("data")
            attachment_source["matrix"] = "sourcexml"
            if isinstance(value, dict) and value.get("result") == 103002:
                attachment_source.update(matrix="sourceEntity", primaryProvenance={
                    **origin, "matrix": "sourcexml", "sourceCode": 103002,
                })
                entity, origin = self._ops_logview_source_entity(api, route, parser_type)
                value = entity.get("sourcexml")
            elif isinstance(value, dict):
                value = value.get("sourcexml")
        if not value or kind == "source-xml" and (not isinstance(value, str) or not value.lstrip().startswith("<")):
            raise FeatureUnavailableError("LogView did not return the requested attachment.", context=origin)
        try:
            payload = value if kind == "source-xml" else json.dumps(value, ensure_ascii=False)
            raw = payload.encode()
        except (ValueError, RecursionError) as exc:
            raise BackendConnectionError("The LogView attachment has an invalid encoding.", context=origin) from exc
        if len(raw) > _LOGVIEW_LIMIT:
            raise BackendConnectionError("The LogView attachment exceeds the allowed size.", context=origin)
        return raw, {**origin, **attachment_source}

    def read_ops(self, operation, request):
        """Read one allowlisted operation through its existing source.

        Args:
            operation: The phase-stable operation name selected by the CLI parser.
            request: Structured arguments for that operation.
        """
        if operation in DETAIL_SOURCES:
            api = OperationSources(self)
            if operation == "quota_details_get" and isinstance(request, dict):
                name = request.get("nickname")
                if isinstance(name, str) and quota_internal_name(name):
                    quota = self._quota_fe(api, {"name": name, "level": "primary"})
                    request = {**request, "nickname": quota.nickname}
            return read_details(api, operation, request)
        detail_readers = {
            "job_quota_usage": job_observation.quota_usage,
            "quota_distribution": job_observation.distribution,
            "project_snapshot_get": job_observation.project_snapshot,
            "job_compare": lambda api, req: job_observation.compare(api, req, self._ops_job_info),
            "quota_ha_restore_plan": plan_quota_ha_restore,
            "tunnel_detail_get": read_tunnel_detail,
            "storage_trend_get": read_storage_trend,
            "billing_metering_get": read_metering,
            "agent_schedule_get": read_agent_schedule,
            "sql_ai_tuning_read": read_sql_ai_tuning,
        }
        if operation in detail_readers:
            return detail_readers[operation](OperationSources(self), request)
        readers = {
            "job_runs_list": self._list_job_runs, "job_history_list": self._ops_jobs,
            "job_anomaly_list": self._ops_job_anomaly,
            "job_top_list": self._ops_jobs, "job_snapshot_list": self._ops_job_snapshot, "job_count": self._ops_job_count,
            "job_rule_check": self._ops_job_evidence, "job_execution_evidence_get": self._ops_job_evidence,
            "job_metrics_query": self._ops_metrics, "quota_metrics_query": self._ops_metrics,
            "tunnel_metrics_query": self._ops_metrics,
            "tunnel_metrics_summary": self._ops_tunnel_summary,
            "quota_list": self._ops_quota, "quota_config_get": self._ops_quota,
            "current_principal_grants_get": self._ops_grants,
            "project_users_list": self._ops_project_users,
            "project_acl_get": self._ops_project_acl,
            "project_user_permissions_get": self._ops_user_permissions,
            "table_grants_get": self._ops_table_grants,
            "project_audit_read": self._ops_project_audit,
            "project_role_policy_get": self._ops_role_policy,
            "trusted_projects_list": self._ops_trusted_projects,
            "billing_charges_query": self._ops_billing, "billing_daily_summary": self._ops_billing,
            "billing_actual_query": self._ops_billing,
            "storage_usage_query": self._ops_storage, "storage_recommendations_list": self._ops_storage,
            "auto_cluster_inventory_list": self._ops_auto_cluster,
            "auto_cluster_recommendations_list": self._ops_auto_cluster,
            "mv_observations_list": self._ops_materialized_views,
            "mv_recommendations_list": self._ops_materialized_views,
            "mv_recommendation_utility_get": self._ops_materialized_views,
            "periodic_tasks_list": self._ops_periodic, "periodic_task_get": self._ops_periodic,
            "periodic_task_job_list": self._ops_periodic,
        }
        reader = readers.get(operation)
        if reader is None:
            raise ValidationError("Unknown read-only operation.")
        return reader(OperationSources(self), operation, request)

    def _ops_job_info(self, api, target):
        fields(target, ("project", "instanceId"))
        project = short_name(target.get("project"))
        instance = path_id(target.get("instanceId"))
        result, origin = api.maxcompute("GetJobInfo", f"/api/v1/jobs/{quote(instance, safe='')}/info", not_found_if_empty=True)
        if result.get("project") != project or result.get("instanceId") != instance or result.get("region") != api.region:
            raise BackendConnectionError("Job evidence did not identify the requested project, region and instance.",
                                         context=origin)
        return result, origin

    def _list_job_runs(self, api, operation, request):
        fields(request, ("project", "quota", "window", "filters", "page"))
        if "quota" in request:
            return self._ops_jobs(api, operation, request)
        project = short_name(request.get("project"))
        filters = job_filters(request)
        if "status" in filters and filters["status"] not in (*JOB_STATUSES, "suspended"):
            raise ValidationError("Select a supported FE job status.")
        if filters.get("status") == "submitted":
            raise FeatureUnavailableError("FE instance listing does not expose an exact submitted-only status.")
        start, end = time_window(request.get("window"), max_days=None)
        limit, cursor = page(request.get("page"), default=50)
        scope_fields = [api.region, self.settings.get("endpoint"), project, start, end, filters, limit]
        scope = ["fe-job-list", sha256(json.dumps(scope_fields, sort_keys=True).encode()).hexdigest()]
        token = source_token(cursor, scope)
        after = None
        if token is not None:
            try:
                stamp, identifier = json.loads(token)
                if type(stamp) is not int or not start <= stamp < end:
                    raise ValueError("invalid cursor timestamp")
                after = (stamp, path_id(identifier))
            except (ValueError, TypeError) as exc:
                raise ValidationError("Use the continuation cursor from the same FE job listing.") from exc
        runs, total, next_key = self.list_job_runs(
            project=project, start=start, end=end, limit=limit, after=after, filters=filters,
        )
        return {
            "runs": runs, "total": total,
            "nextCursor": source_cursor(json.dumps(next_key), scope) if next_key is not None else None,
            "window": request["window"],
            "windowTimeField": "instance.start_time",
            "provenance": api.provenance("ListInstances", service="MaxCompute FE"),
            "coverage": {
                "basis": "visible-fe-instances", "complete": cursor is None and next_key is None,
                "retentionVerified": False, "snapshotStable": False,
            },
            **({"filters": filters} if filters else {}),
        }

    def _job_top_windows(self, api, request, start, end):
        """A global Top N only needs the first N candidates from each disjoint window."""
        limit, cursor = page(request.get("page"), default=5)
        if cursor is not None:
            raise ValidationError("For a continuation cursor, query its original window of at most seven days.")
        candidates = {}
        windows = []
        summary = None
        for left in range(start, end, JOB_PAGE_SECONDS):
            right = min(left + JOB_PAGE_SECONDS, end)
            window = {"start": datetime.fromtimestamp(left, timezone.utc).isoformat(),
                      "end": datetime.fromtimestamp(right, timezone.utc).isoformat()}
            part = self._ops_jobs(api, "job_top_list", {**request, "window": window})
            if summary is None:
                summary = {k: part[k] for k in ("scope", "metric", "sourceField", "order", "filters") if k in part}
            elif part["scope"] != summary["scope"]:
                raise FeatureUnavailableError("The resolved job scope changed across ranking windows.")
            windows.append({key: part[key] for key in ("window", "total", "provenance", "coverage")})
            for run in part["runs"]:
                ref = run["jobRef"]
                key = (ref["project"], ref["instanceId"])
                if key not in candidates or candidates[key]["metricValue"] < run["metricValue"]:
                    candidates[key] = run
        ranked = sorted(candidates.values(), key=lambda run: run["metricValue"], reverse=True)[:limit]
        total = sum(w["total"] for w in windows)
        return {
            **summary,
            "runs": ranked, "window": request["window"], "windows": windows,
            "total": total, "nextCursor": None,
            "provenance": {"action": "ListJobInfos", "region": api.region, "provider": "MaxCompute"},
            "coverage": {
                "sourceRows": sum(w["coverage"]["sourceRows"] for w in windows),
                "unavailableMetricRows": sum(w["coverage"]["unavailableMetricRows"] for w in windows),
                "complete": total == len(ranked) and all(w["coverage"]["complete"] for w in windows),
                "snapshotStable": False,
            },
        }

    def _ops_jobs(self, api, operation, request):
        status = job_type = None
        top = operation == "job_top_list"
        metric = request.get("metric") if top else None
        if top and (not isinstance(metric, str) or metric not in JOB_SORT_METRICS):
            raise ValidationError("Select cpu, memory, input_bytes or duration.")
        principal = top and request.get("scope") == "principal"
        if operation == "job_history_list":
            fields(request, ("anchor", "window", "page"))
            target = fields(request.get("anchor"), ("project", "instanceId"))
            project = short_name(target.get("project"))
            quota, ids = None, None
        else:
            fields(request, ("project", "quota", "window", "filters", "page") + (("metric", "scope") if top else ()))
            target = None
            project = short_name(request["project"]) if "project" in request else None
            quota = quota_ref(request["quota"]) if "quota" in request else None
            filters = job_filters(request)
            ids = filters.get("instanceIds")
            if "status" in filters:
                status = filters["status"]
                if status not in JOB_STATUSES:
                    raise ValidationError("Select a supported source job status.")
            job_type = filters.get("jobType")
        if (not project and not quota and not principal
                or top and "scope" in request and (not principal or project or quota)):
            raise ValidationError("Specify a project or compute Quota, or use explicit principal scope for Top jobs.")
        start, end = time_window(request.get("window"), max_days=31 if top else 7)
        if top and end - start > JOB_PAGE_SECONDS:
            return self._job_top_windows(api, request, start, end)
        if quota and (quota.get("level") or quota.get("parent") or quota_internal_name(quota["name"])):
            observed_quota = self._quota_fe(api, quota, project=project)
            quota = self._quota_nickname(observed_quota)
        signature = None
        if target is not None:
            observed, anchor_origin = self._ops_job_info(api, target)
            signature = observed.get("signature")
            if not isinstance(signature, str) or not signature:
                raise FeatureUnavailableError("The original instance has no observed source signature.", context=anchor_origin)
        scope = [operation, api.region, project, quota, start, end, target, signature, ids]
        if status or job_type:
            scope.append([status, job_type])
        if top:
            scope.append(metric)
        number, limit, bound = numbered_page(request.get("page"), scope, default=5 if top else 50)
        body = {"from": start, "to": end}
        if project:
            body["projectList"] = [project]
        if quota:
            body["quotaNickname"] = quota["name"]
        if signature:
            body["signatureList"] = [signature]
        if ids is not None:
            body["instanceIdList"] = ids
        if status:
            body["statusList"] = [status]
        if job_type:
            body["typeList"] = [job_type]
        order_column = JOB_SORT_METRICS[metric] if top else "submittedAtTime"
        result, origin = api.maxcompute("ListJobInfos", "/api/v1/jobs", method="POST", body=body, query={
            "region": api.region, "pageNumber": number, "pageSize": limit,
            "orderColumn": order_column, "ascOrder": False,
        })
        if result.get("pageNumber") != number or result.get("pageSize") != limit:
            raise BackendConnectionError("The job page did not match the requested page.")
        rows = response_list(result, "jobInfoList", limit)
        runs = []
        for row in rows:
            instance_id, row_project = row.get("instanceId"), row.get("project")
            started = row.get("submittedAtTime")
            if (not row_project or not instance_id or row.get("region") != api.region or
                    project and row_project != project or quota and row.get("quotaNickname") != quota["name"]
                    or ids is not None and instance_id not in ids or signature and row.get("signature") != signature
                    or status and str(row.get("status", "")).lower() != status
                    or job_type and row.get("jobType") != job_type
                    or type(started) not in (int, float) or not start <= started < end):
                raise BackendConnectionError("A source job was outside the requested result scope.")
            if top:
                value = row.get(order_column)
                # ListJobInfos uses -1 for unavailable resource metrics, including on
                # SQLCost and cancelled jobs. Validate the original scope even for these.
                if metric != "duration" and value == -1:
                    continue
                if type(value) not in (int, float) or value < 0 or (type(value) is float and not math.isfinite(value)):
                    raise FeatureUnavailableError("The source returned an invalid job metric.", context=origin)
                if runs and runs[-1]["metricValue"] < value:
                    raise FeatureUnavailableError("The source job metrics are not in descending order.", context=origin)
            runs.append({
                "jobRef": {"project": row_project, "instanceId": instance_id},
                "status": row.get("status"), "owner": row.get("jobOwner"), "signature": row.get("signature"),
                **({"jobType": row["jobType"]} if "jobType" in row else {}),
                "submitTime": started, "startTime": row.get("runningAtTime"), "endTime": row.get("endAtTime"),
                "duration": row.get("runningTime"), "inputBytes": row.get("inputBytes"),
                **({"metricValue": row[order_column]} if top else {}),
            })
        continuation = next_page(result, rows, number, limit, bound)
        data = {
            "runs": runs, "total": result.get("totalCount"), "nextCursor": continuation,
            "window": request["window"], "provenance": origin,
            "coverage": {"complete": number == 1 and continuation is None, "snapshotStable": False},
        }
        if target is not None:
            data.update(anchor=target, anchorProvenance=anchor_origin,
                        matchingMethod={"kind": "source-signature-and-project", "signature": signature,
                                        "sameInputsProven": False, "samePlanProven": False})
        if status or job_type:
            data["filters"] = {key: value for key, value in (("status", status), ("jobType", job_type)) if value}
        if top:
            # Offsets and total refer to the unfiltered source page.
            data["coverage"].update(sourceRows=len(rows), unavailableMetricRows=len(rows) - len(runs),
                                    complete=number == 1 and len(runs) == data["total"])
            data.update(metric=metric, sourceField=order_column, order="descending",
                        scope="principal" if principal else {"project": project, "quota": quota})
        return data

    def _ops_job_anomaly(self, api, _operation, request):
        fields(request, ("project", "scope", "quota", "instanceIds", "status", "types", "orderBy",
                         "asc", "window", "page"))
        project = short_name(request["project"]) if "project" in request else None
        quota = None
        if "quota" in request:
            quota = path_id(fields(request["quota"], ("name",)).get("name"))
            if "," in quota:
                raise ValidationError("Use one exact Quota nickname.")
        if project or quota:
            if "scope" in request:
                raise ValidationError("Use principal scope alone.")
        elif request.get("scope") != "principal":
            raise ValidationError("Specify a project, Quota nickname or explicit principal scope.")
        start, end = time_window(request.get("window"))
        limit, cursor = page(request.get("page"))
        return list_anomalies(api, request, project, quota, start, end, limit, cursor)

    def _ops_job_count(self, api, _operation, request):
        fields(request, ("scope", "project", "window", "statuses", "source"))
        project = short_name(request["project"]) if "project" in request else None
        if (project and "scope" in request) or (not project and request.get("scope") != "principal"):
            raise ValidationError("Specify one project or explicit principal scope for job counts.")
        source = request.get("source", "fe")
        if source not in ("fe", "observation") or (project and source == "observation"):
            raise ValidationError("Use FE for a project or choose FE or observation for principal scope.")
        start, end = time_window(request.get("window"))
        statuses = request.get("statuses", ["terminated", "failed", "cancelled"])
        if (not isinstance(statuses, list) or not statuses or any(status not in JOB_STATUSES for status in statuses)
                or len(set(statuses)) != len(statuses)):
            raise ValidationError("Select distinct source job statuses.")
        if source == "fe":
            from .job_inspection import inspect_jobs

            if statuses == ["submitted"]:
                raise FeatureUnavailableError("FE does not expose submitted-only counts. Use observation for index counts.")
            return inspect_jobs(self.client, api.region, project, request["window"], start, end, statuses)
        counts, origins = {}, {}
        for status in statuses:
            response = api.read("GetJobCount", "/api/v1/jobs/count", query={"from": start, "to": end, "status": status})
            count = response.get("data")
            if type(count) is not int or count < 0:
                raise BackendConnectionError("The source did not return a valid job count.")
            counts[status] = count
            origins[status] = api.provenance("GetJobCount", response.get("requestId"), service="MaxCompute")
        return {"scope": "principal", "region": api.region, "window": request["window"], "counts": counts,
                "coverage": {"snapshotStable": False}, "provenance": origins}

    def _ops_job_snapshot(self, api, _operation, request):
        fields(request, ("project", "quota", "status", "window", "page"))
        project = short_name(request["project"]) if "project" in request else None
        quota = quota_ref(request["quota"]) if "quota" in request else None
        if quota and "parent" in quota:
            raise ValidationError("The job snapshot source requires an exact Quota nickname without a parent.")
        if not project and not quota:
            raise ValidationError("Specify a project or compute Quota for job snapshots.")
        status = request.get("status")
        if "status" in request and status not in JOB_STATUSES:
            raise ValidationError("Select a supported source job status.")
        start, end = time_window(request.get("window"), max_days=1)
        if quota and (quota.get("level") or quota_internal_name(quota["name"])):
            quota = self._quota_nickname(self._quota_fe(api, quota, project=project))
            if quota.get("parent"):
                raise ValidationError("The job snapshot source has no verified child-Quota scope.")
        source_start = end - 180
        binding = ["job-snapshot", api.region, project, start, end]
        if quota or status:
            binding.extend((quota, status))
        number, limit, bound = numbered_page(request.get("page"), binding)
        body = {"from": start, "to": end}
        if project:
            body["projectList"] = [project]
        if quota:
            body["quotaNickname"] = quota["name"]
        if status:
            body["statusList"] = [status]
        result, origin = api.maxcompute("ListJobSnapshotInfos", "/api/v1/jobs/snapshot", method="POST",
            body=body, query={
                "region": api.region, "orderColumn": "snapshotTime", "ascOrder": False,
                "pageNumber": number, "pageSize": limit,
            })
        if result.get("pageNumber") != number or result.get("pageSize") != limit:
            raise BackendConnectionError("The snapshot page did not match the requested page.")
        rows = response_list(result, "jobInfoList", limit)
        resources = ("cpuRequest", "cpuUsage", "memoryRequest", "memoryUsage")
        snapshots = []
        for row in rows:
            timestamp = row.get("snapshotTime")
            row_project = row.get("project")
            row_status = row.get("status")
            if (not isinstance(row_project, str) or not row_project or project and row_project != project
                    or quota and row.get("quotaNickname") != quota["name"]
                    or status and (not isinstance(row_status, str) or row_status.casefold() != status)
                    or row.get("region") != api.region or not row.get("instanceId")
                    or type(timestamp) is not int or not source_start <= timestamp <= end
                    or any(type(row.get(key)) is not int or row[key] < 0 for key in resources)):
                raise BackendConnectionError("The source snapshot did not match the requested scope or resource fields.")
            if not start <= timestamp < end:
                continue
            observation = {"jobRef": {"project": row_project, "instanceId": row["instanceId"]},
                           "snapshotTime": timestamp, **{key: row[key] for key in resources}}
            if quota:
                observation["quotaNickname"] = row["quotaNickname"]
            if status:
                observation["status"] = row_status
            snapshots.append(observation)
        cursor = next_page(result, rows, number, limit, bound)
        target = {key: request[key] for key in ("project", "quota", "status", "window") if key in request}
        return {**target, "snapshots": snapshots, "nextCursor": cursor,
                "sourceWindow": {"startEpochSec": source_start, "endEpochSec": end},
                "coverage": {"complete": start >= source_start and number == 1 and cursor is None, "singleInstant": len(snapshots) > 0 and
                             len({row["snapshotTime"] for row in snapshots}) == 1}, "provenance": origin}

    def _ops_logview_instance(self, api, target):
        route = logview_route(target)
        message = "No usable parser type was returned for the exact instance."
        try:
            parser_response = api.read("GetTaskType", f"{route}/taskType", query={"h": " "})
        except NotFoundError as exc:
            # Public POP maps expired LogView records to an HTTP error.
            context = exc.context or {}
            if context.get("httpStatus") != 404 or context.get("sourceCode") != "OBJECT_NOT_EXIST":
                raise
            parser_response = {"requestId": context.get("requestId"), "httpCode": 404,
                               "errorCode": "OBJECT_NOT_EXIST"}
        parser_type = parser_response.get("data")
        parser_origin = api.provenance("GetTaskType", parser_response.get("requestId"), service="MaxCompute")
        # The regional endpoint can return the same error in PopResult, or omit null data.
        status = parser_response.get("httpCode")
        code = parser_response.get("errorCode")
        missing = status == 404 and code in ("OBJECT_NOT_EXIST", "ODPS-0424111")
        empty = (status in (None, 200) and not code and not parser_response.get("errorMsg")
                 and ("data" in parser_response or parser_origin["requestId"])
                 and parser_response.keys() <= {"requestId", "RequestId", "data", "httpCode", "errorCode",
                                                "errorMsg", "Success", "isSuccess", "success"})
        if (parser_type in (None, "") and (missing or empty)
                and all(parser_response.get(key, True) is True for key in ("Success", "isSuccess", "success"))):
            raise FeatureUnavailableError(message, context={**parser_origin, "sourceCode": "LOGVIEW_PARSER_UNAVAILABLE"})
        if not isinstance(parser_type, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,100}", parser_type):
            raise BackendConnectionError(message, context=parser_origin)
        return route, parser_type, parser_origin

    def _ops_logview_details(self, api, target, section, limit):
        if type(limit) is not int or not 1 <= limit <= 100:
            raise ValidationError("LogView evidence limit must be an integer from 1 to 100.")
        result = {"target": {**fields(target, ("project", "instanceId")), "region": api.region}, "section": section}
        direct = {
            "substatus-history": ("GetSubStatusHistory", "subStatusHistory"),
            "operation-history": ("GetOperationHistory", "operationHistory"),
        }
        if section in direct:
            action, endpoint = direct[section]
            path = f"{logview_route(target)}/{endpoint}"
        else:
            route, parser_type, parser_origin = self._ops_logview_instance(api, target)
            matrix = "innerjobgraph" if section == "job-graph" else "logviewHistory"
            action, path = "GetMatrixByParserTypeAndId", f"{route}/type/{parser_type}/matrix/{matrix}"
            result.update(parserType=parser_type, parserProvenance=parser_origin)
        response = api.read(action, path, query={"h": " "})
        origin = api.provenance(action, response.get("requestId"), service="MaxCompute")
        value = response.get("data")
        if section == "job-graph" and value is not None:
            graph, complete = logview_graph(value, limit, origin)
            result["value"] = graph
            if graph is not None and value.get("firstFuxiTask") is not None:
                task_graph, task_complete = logview_graph(value["firstFuxiTask"], limit, origin)
                graph["firstFuxiTask"] = task_graph
                complete = complete and task_complete
            if graph is None and type(value.get("result")) is int:
                result["sourceResult"] = value["result"]
        elif isinstance(value, list) and section != "job-graph":
            if not all(isinstance(row, dict) for row in value[:limit]):
                raise BackendConnectionError("LogView returned a malformed history row.", context=origin)
            rows = [logview_fields(row, LOGVIEW_HISTORY_FIELDS[section]) for row in value[:limit]]
            result.update(value=rows, sourceCount=len(value))
            complete = len(value) <= limit and all(rows)
        elif value is None:
            result["value"] = None
            complete = False
        else:
            raise BackendConnectionError("LogView returned an invalid history collection.", context=origin)
        result["sectionStatus"] = {section: "unavailable" if result["value"] is None else "available"}
        result["coverage"] = {"complete": complete}
        result["provenance"] = origin
        return result

    def _ops_instance_evidence(self, api, target, stage_limit=None, *, logview=None):
        route, parser_type, parser_origin = logview or self._ops_logview_instance(api, target)
        source = "GetMatrixByParserTypeAndId"
        value, origin = api.maxcompute(
            source, f"{route}/type/{parser_type}/matrix/logviewBasic", query={"h": " "},
            not_found_if_empty=True,
        )
        if (value.get("projectName") != target["project"] or value.get("id") != target["instanceId"]
                or value.get("regionId") != api.region):
            raise BackendConnectionError("The source did not identify the requested project, region and instance.", context=origin)
        status = value.get("status")
        context = {"instanceId": value["id"], "project": value["projectName"], "region": value["regionId"],
                   "parserType": parser_type, "timeUnit": "epoch_milliseconds"}
        if isinstance(status, str) and re.fullmatch(r"[A-Za-z0-9_-]{1,64}", status):
            context["status"] = status
        for key in ("startTime", "endTime"):
            if type(value.get(key)) is int and value[key] > 0:
                context[key] = value[key]
        # These are current positions. Terminated jobs may report zeros even after waiting.
        for key in ("queueLength", "waitingPosition"):
            if type(value.get(key)) is int and value[key] >= 0:
                context[key] = value[key]
        start, end = context.get("startTime"), context.get("endTime")
        if start is not None and end is not None and end >= start:
            context["wallClockMs"] = end - start
        if type(value.get("latency")) is int and value["latency"] >= 0:
            context["sourceLatencyMs"] = value["latency"]
        result = {
            "target": target, "instance": context, "sectionStatus": {"instance": "available"},
            "provenance": origin,
            "parserProvenance": parser_origin,
            "coverage": {"complete": "status" in context and "wallClockMs" in context},
        }
        if stage_limit is None:
            return result

        source_stages = value.get("subStatus")
        stages = []
        if isinstance(source_stages, list):
            for row in source_stages:
                if not isinstance(row, dict):
                    continue
                name, timestamp = row.get("description"), row.get("startTime")
                if (not isinstance(name, str) or not re.fullmatch(r"[^\x00-\x1f\x7f]{1,160}", name)
                        or not isinstance(timestamp, str) or len(timestamp) > 48):
                    continue
                try:
                    # LogView also emits offsets such as " +0800", which Python 3.9 rejects.
                    normalized = re.sub(
                        r" ?([+-][0-9]{2}):?([0-9]{2})$", r"\1:\2", timestamp.replace("Z", "+00:00"),
                    )
                    if datetime.fromisoformat(normalized).utcoffset() is None:
                        continue
                except ValueError:
                    continue
                stages.append({"name": name, "startTime": timestamp})
                if len(stages) == stage_limit:
                    break
        result["timeline"] = stages
        result["sectionStatus"]["timeline"] = "available" if stages else "unavailable"
        result["coverage"]["timelineSourceCount"] = len(source_stages) if isinstance(source_stages, list) else None
        result["coverage"]["timelineReturned"] = len(stages)
        result["coverage"]["complete"] = result["coverage"]["complete"] and bool(stages) and (
            len(stages) == stage_limit or len(stages) == len(source_stages)
        )
        return result

    def _ops_logview_source_entity(self, api, route, parser_type):
        action = "GetMatrixByParserTypeAndId"
        response = api.read(action, f"{route}/type/{parser_type}/matrix/sourceEntity", query={"h": " "})
        origin = api.provenance(action, response.get("requestId"), service="MaxCompute")
        value = response.get("data")
        if value is not None and not isinstance(value, dict):
            raise BackendConnectionError("The source entity response is not an object.", context=origin)
        return value or {}, origin

    def _ops_mv_refresh_evidence(self, api, target, view):
        fields(view, ("schema", "name"))
        view = {"schema": short_name(view.get("schema")), "name": short_name(view.get("name"))}
        binding = self._ops_logview_instance(api, target)
        instance_result = self._ops_instance_evidence(api, target, logview=binding)
        route, parser_type, parser_origin = binding
        source, origin = self._ops_logview_source_entity(api, route, parser_type)
        script = source.get("script")
        identifier = r"(?:`[A-Za-z_][A-Za-z0-9_-]*`|[A-Za-z_][A-Za-z0-9_]*)"
        statement = re.fullmatch(
            rf"\s*ALTER\s+MATERIALIZED\s+VIEW\s+({identifier}(?:\s*\.\s*{identifier}){{1,2}})\s+REBUILD\s*;?\s*",
            script, re.IGNORECASE,
        ) if isinstance(script, str) and len(script) <= 4096 else None
        expected = [target["project"], view["schema"], view["name"]]
        attribution = "unverified"
        if statement:
            parts = [part.strip().strip("`") for part in statement[1].split(".")]
            if len(parts) == 2:
                settings = source.get("settings")
                if isinstance(settings, dict) and "settings" in settings:
                    serialized = settings["settings"]
                    try:
                        settings = json.loads(serialized) if isinstance(serialized, str) and len(serialized) <= 65536 else None
                    except (ValueError, RecursionError):
                        settings = None
                if isinstance(settings, dict) and all(str(settings.get(name)).lower() == "true" for name in (
                    "odps.namespace.schema", "odps.sql.allow.namespace.schema",
                )):
                    parts.insert(0, target["project"])
            if len(parts) == 3:
                attribution = "matched" if parts == expected else "mismatch"
        instance = instance_result["instance"]
        refresh_status = {"Success": "success", "Failed": "failed", "Cancelled": "cancelled"}.get(
            instance.get("status"), "unknown",
        ) if attribution == "matched" else "unknown"
        return {
            "target": target, "view": view, "instance": instance, "attribution": attribution,
            "refreshStatus": refresh_status, "coverage": {"complete": refresh_status != "unknown"},
            "provenance": origin, "instanceProvenance": instance_result["provenance"],
            "parserProvenance": parser_origin,
        }

    def _ops_job_sections(self, api, request):
        target, sections = request.get("target"), request["sections"]
        logview_route(target)
        if ("view" in request or len(sections) > len(JOB_EVIDENCE_SECTIONS)
                or any(not isinstance(name, str) or name not in JOB_EVIDENCE_SECTIONS for name in sections)
                or len(set(sections)) != len(sections)):
            raise ValidationError("Select up to nine distinct job sections. Request mv-refresh separately with a view.")
        limited = LOGVIEW_DETAILS_SECTIONS | {"timeline"}
        if "limit" in request:
            limit = request["limit"]
            maximum = 50 if "timeline" in sections else 100
            if not limited.intersection(sections) or type(limit) is not int or not 1 <= limit <= maximum:
                raise ValidationError(f"Use a limit from 1 to {maximum} for timeline or LogView details.")

        results, statuses = {}, {}
        failure = None
        complete = True
        for name in sections:
            item = {"target": target, "sections": [name]}
            if "limit" in request and name in limited:
                item["limit"] = request["limit"]
            operation = "job_rule_check" if name == "rules" else "job_execution_evidence_get"
            try:
                data = self._ops_job_evidence(api, operation, item)
            except MaxCError as exc:
                unavailable = isinstance(exc, (FeatureUnavailableError, NotFoundError))
                statuses[name] = "unavailable" if unavailable else "failed"
                results[name] = {"status": statuses[name], "error": exc.to_payload().to_dict()}
                complete = False
                if not unavailable and failure is None:
                    failure = exc
            else:
                key = "sourceEntity" if name == "source-entity" else name
                statuses[name] = data["sectionStatus"][key]
                results[name] = {"status": statuses[name], "data": data}
                complete &= statuses[name] == "available" and data.get("coverage", {}).get("complete", False)
        result = {"target": target, "sections": results, "sectionStatus": statuses, "coverage": {"complete": complete}}
        # Keep access denials and source integrity errors nonzero even when a
        # different, explicitly requested section was available.
        if failure is not None:
            failure.context = {**(failure.context or {}), **result}
            raise failure
        return result

    def _ops_job_evidence(self, api, operation, request):
        fields(request, ("target", "sections", "limit", "view"))
        target = request.get("target")
        sections = request.get("sections", ["context"])
        if operation == "job_execution_evidence_get" and isinstance(sections, list) and len(sections) > 1:
            return self._ops_job_sections(api, request)
        logview_detail = isinstance(sections, list) and len(sections) == 1 and isinstance(
            sections[0], str) and sections[0] in LOGVIEW_DETAILS_SECTIONS
        if "limit" in request and sections != ["timeline"] and not logview_detail:
            raise ValidationError("Limit applies only to instance timelines and LogView details.")
        if "view" in request and sections != ["mv-refresh"]:
            raise ValidationError("View scope applies only to materialized view refresh evidence.")
        if operation == "job_execution_evidence_get":
            if logview_detail:
                return self._ops_logview_details(api, target, sections[0], request.get("limit", 50))
            if sections == ["mv-refresh"]:
                return self._ops_mv_refresh_evidence(api, target, request.get("view"))
            if sections == ["instance"]:
                return self._ops_instance_evidence(api, target)
            if sections == ["source-entity"]:
                route, parser_type, parser_origin = self._ops_logview_instance(api, target)
                value, origin = self._ops_logview_source_entity(api, route, parser_type)
                fields_present = [
                    key for key, expected_type in (("settings", dict), ("sourcexml", str), ("script", str))
                    if isinstance(value.get(key), expected_type) and value[key]
                ]
                return {
                    "target": target, "parserType": parser_type, "sourceFields": fields_present,
                    "sectionStatus": {"sourceEntity": "available" if fields_present else "unavailable"},
                    "provenance": origin, "parserProvenance": parser_origin,
                }
            if sections == ["timeline"]:
                limit = request.get("limit", 10)
                if type(limit) is not int or not 1 <= limit <= 50:
                    raise ValidationError("Timeline limit must be an integer from 1 to 50.")
                return self._ops_instance_evidence(api, target, stage_limit=limit)
        if operation == "job_rule_check":
            fields(target, ("project", "instanceId"))
            short_name(target.get("project"))
            path_id(target.get("instanceId"))
            result, rule_origin = read_sql_job_diagnosis(api, target)
            source_status = result.get("status")
            source_status = source_status if isinstance(source_status, str) and len(source_status) <= 128 else None
            rules = normalize_scene_results(result.get("sceneResults"), target, rule_origin) if source_status == "Success" else []
            # Report this lookup only. Stored rows cannot certify exhaustive evaluation
            # or decide whether a caller may read other evidence for the same job.
            status = {"Success": "completed", "InProgress": "pending", "Failed": "failed"}.get(
                source_status, "unavailable",
            )
            availability = "available" if status == "completed" else "unavailable"
            return {
                "operation": operation, "status": status,
                "target": target, "sourceStatus": source_status, "rules": rules,
                "ruleStatus": availability, "storedResultsReadStatus": "completed" if status == "completed" else "unavailable",
                "evaluationStatus": status if status in ("pending", "failed") else "unknown",
                "provenance": {**rule_origin, "visibility": "Private"},
                "sectionStatus": {"rules": availability},
                "coverage": {"complete": False, "returned": len(rules), "exhaustiveRuleCoverageProven": False},
                "requiresCommittedEvidenceRef": bool(rules),
                "limitations": ["Stored candidate rows do not prove that all rules finished evaluation."],
            }
        if sections != ["context"]:
            raise FeatureUnavailableError("Select context, instance or timeline for stored job evidence.")
        info, origin = self._ops_job_info(api, target)
        facts = ("instanceId", "project", "region", "jobType", "status", "jobOwner", "quotaNickname",
                 "signature", "submittedAtTime", "runningAtTime", "endAtTime", "runningTime", "inputBytes")
        return {
            "target": target, "context": {key: info[key] for key in facts if key in info},
            "sectionStatus": {"context": "available"}, "provenance": origin, "coverage": {"complete": True},
        }

    def _quota_tenant_id(self):
        if self.client.project:
            return None
        tenant_id = self.client.default_tenant.tenant_id
        if not tenant_id:
            raise FeatureUnavailableError("The authenticated tenant is required for a Quota read without a default project.")
        return str(tenant_id)

    def _read_quota_fe(self, api, name, tenant_id):
        try:
            quota = self.client.get_quota(name, region_id=api.region,
                                          **({"tenant_id": tenant_id} if tenant_id else {}))
            quota.reload()
            return quota
        except MaxCError:
            raise
        except Exception as exc:
            raise translate_odps_error(exc, "get_quota") from exc

    def _quota_fe(self, api, ref, *, project=None):
        if project is not None:
            self.describe_project(project)
        tenant_id = self._quota_tenant_id()
        target = ref["name"]
        parent = ref.get("parent")
        lookup = target
        root = regional = None
        if parent and (quota_internal_name(target) or quota_internal_name(parent["name"])):
            root = self._quota_fe(api, {"name": parent["name"], "level": "primary"})
            canonical_parent = {"name": root.nickname}
            regional, _, _ = self._regional_quota(api, {"name": target, "parent": canonical_parent})
            lookup = path_id(regional["nickName"])
        try:
            quota = self._read_quota_fe(api, lookup, tenant_id)
        except NotFoundError:
            if parent or not quota_internal_name(target):
                raise
            # FE's direct path can be nickname-only. Search only the current
            # caller-visible inventory and require one exact internal name.
            quotas = self.client.quotas.iterate(region_id=api.region, tenant=tenant_id) if tenant_id else (
                self.client.list_quotas(region_id=api.region)
            )
            visible = list(islice(quotas, 1001))
            candidates = [item for item in visible if item.name == target and item.region_id == api.region
                          and (tenant_id is None or str(item.tenant_id or "") == tenant_id)]
            if len(visible) > 1000 or len(candidates) != 1:
                raise FeatureUnavailableError(
                    "The current quota inventory cannot resolve the internal name uniquely; supply the exact nickname or parent."
                ) from None
            quota = self._read_quota_fe(api, path_id(candidates[0].nickname), tenant_id)
        observed_parent = fe_quota_parent(quota)
        if (not quota_matches(target, quota.nickname, quota.name) or quota.region_id != api.region
                or tenant_id and str(quota.tenant_id or "") != tenant_id
                or parent and not quota_matches(parent["name"], observed_parent["nickname"], observed_parent["name"])
                or root is not None and (quota.parent_id != root.id or quota.id != regional.get("id"))):
            raise BackendConnectionError("The FE did not verify the exact Quota scope.")
        if ref.get("level") is not None:
            actual = "secondary" if any(observed_parent.values()) else "primary"
            if actual != ref["level"]:
                raise ValidationError("The supplied Quota level conflicts with the verified Quota identity.")
        return quota

    def _quota_nickname(self, quota):
        result = {"name": path_id(quota.nickname)}
        parent = fe_quota_parent(quota)["nickname"]
        if parent:
            result["parent"] = {"name": path_id(parent)}
        return result

    def _regional_quota(self, api, ref, *, tunnel=False):
        parent = ref.get("parent", ref)["name"]
        result, origin = api.maxcompute("QueryQuota", f"/api/v1/quotas/{quote(parent, safe='')}/query")
        valid_type = r"TUNNEL_SERVICE" if tunnel else r"FUXI_[A-Z0-9_]+"
        if (result.get("nickName") != parent or result.get("regionId") != api.region
                or not re.fullmatch(valid_type, result.get("type") or "") or result.get("parentId") is not None
                or not result.get("tenantId") or not result.get("id")):
            raise BackendConnectionError("The source returned a different Quota root.")
        if "parent" in ref:
            children = response_list(result, "subQuotaInfoList", 1000)
            matched = [child for child in children
                       if quota_matches(ref["name"], child.get("nickName"), child.get("name"))]
            if len(matched) != 1 or matched[0].get("parentId") != result.get("id"):
                raise BackendConnectionError("The source did not verify the exact child Quota.")
            selected = matched[0]
        else:
            selected = result
        if (selected.get("regionId") != api.region or selected.get("tenantId") != result.get("tenantId")
                or not re.fullmatch(valid_type, selected.get("type") or "")):
            raise BackendConnectionError("The source returned a Quota outside the requested scope.")
        return selected, origin, result.get("name")

    def _quota_detail(self, api, ref, *, project=None, tunnel=False):
        quota = self._quota_fe(api, ref, project=project)
        nickname = self._quota_nickname(quota)
        selected, origin, root_name = self._regional_quota(api, nickname, tunnel=tunnel)
        if (selected.get("id") != quota.id or selected.get("name") != quota.name or
                selected.get("nickName") != quota.nickname or selected.get("tenantId") != quota.tenant_id):
            raise BackendConnectionError("The FE and regional sources returned different Quota identities.")
        return selected, origin, root_name if tunnel else nickname.get("parent", {}).get("name")

    def _ops_quota(self, api, operation, request):
        fields(request, ("kind", "project", "page", "quota", "sections"))
        if operation == "quota_list" and request.get("kind") == "tunnel":
            return read_tunnel_quotas(api, request)
        if request.get("kind", "compute") != "compute":
            raise ValidationError("Quota configuration reads support compute Quotas.")
        project = short_name(request["project"]) if "project" in request else None
        if operation == "quota_config_get":
            target = quota_ref(request.get("quota"))
            sections = request.get("sections", ["basic"])
            if sections == ["detail"]:
                if project is not None:
                    self.describe_project(project)
                if (target.get("level") or quota_internal_name(target["name"]) or
                        quota_internal_name(target.get("parent", {}).get("name", ""))):
                    quota, origin, _ = self._quota_detail(api, target)
                else:
                    quota, origin, _ = self._regional_quota(api, target)
                detail_fields = (
                    "nickName", "id", "name", "type", "status", "regionId", "parentId",
                    "billingPolicy", "parameter", "cluster", "scheduleInfo",
                )
                detail = {key: quota[key] for key in detail_fields if key in quota}
                if "subQuotaInfoList" in quota:
                    children = quota["subQuotaInfoList"]
                    if children is not None:
                        children = response_list(quota, "subQuotaInfoList", 1000)
                        if any(child.get("parentId") != quota["id"] or child.get("regionId") != api.region
                               or child.get("tenantId") != quota["tenantId"] for child in children):
                            raise BackendConnectionError("The source returned a child outside the exact Quota scope.")
                        children = [{key: child[key] for key in detail_fields if key in child} for child in children]
                    detail["subQuotaInfoList"] = children
                return {
                    "target": target, "detail": detail, "perSectionStatus": {"detail": "available"},
                    "provenance": origin, "coverage": {"scope": "exact-target"},
                }
            if sections != ["basic"]:
                raise ValidationError("Select either the basic or the detail Quota section.")
            info = fe_quota_snapshot(self._quota_fe(api, target, project=project), api.region)
            if not (info["type"] or "").startswith("FUXI_"):
                raise FeatureUnavailableError("The FE does not identify the target as a compute Quota.")
            return {
                "target": target, "basic": info, "perSectionStatus": {"basic": "available"},
                "provenance": api.provenance("GetQuota", service="MaxCompute FE"),
                "coverage": {"scope": "exact-target", "complete": True},
            }
        if project is not None:
            self.describe_project(project)
        scope = [operation, api.region, project]
        limit, token = page(request.get("page"), default=50)
        start = collection_offset(token, scope)
        try:
            tenant_id = self._quota_tenant_id()
            quotas = (self.client.quotas.iterate(region_id=api.region, tenant=tenant_id)
                      if tenant_id else self.client.list_quotas(region_id=api.region))
            window = list(islice(quotas, start, start + limit + 1))
            rows = [fe_quota_snapshot(item, api.region) for item in window[:limit]]
            if tenant_id and any(str(row.get("tenantId") or "") != tenant_id for row in rows):
                raise BackendConnectionError("The FE returned a Quota outside the authenticated tenant.")
        except MaxCError:
            raise
        except Exception as exc:
            raise translate_odps_error(exc, "list_quotas") from exc
        return {
            "quotas": rows, "nextCursor": collection_cursor(start + limit, scope) if len(window) > limit else None,
            "provenance": api.provenance("ListQuotas", service="MaxCompute FE"),
            "coverage": {"scope": "principal-visible-page", "complete": len(window) <= limit, "childrenComplete": False},
        }

    def _ops_grants(self, api, _operation, request):
        fields(request, ("project",))
        project = short_name(request.get("project"))
        try:
            grants = self.client.execute_security_query("SHOW GRANTS", project=project, output_json=False)
        except Exception as exc:
            raise translate_odps_error(exc, "show_grants") from exc
        if not isinstance(grants, (str, dict, list)):
            raise BackendConnectionError("The source returned no raw grants result.")
        return {
            "target": {"project": project, "subject": "current_principal"},
            "grants": grants, "provenance": api.provenance("SHOW GRANTS", service="MaxCompute FE"),
            "coverage": {"complete": False},
        }

    def _ops_project_users(self, api, operation, request):
        fields(request, ("project", "page", "view", "userName", "userId"))
        project = short_name(request.get("project"))
        view = request.get("view", "names")
        if view not in ("names", "details"):
            raise ValidationError("Select names or details for the project user list.")
        filters = {key: source_id(request[key]) for key in ("userName", "userId") if key in request}
        number, limit, binding = numbered_page(
            request.get("page"), [operation, api.region, project, view, filters], default=10,
        )
        data, origin = api.maxcompute("PageQueryProjectUserInfo", f"/api/v1/projects/{project}/userInfo/pageQuery",
            query={**filters, "pageNumber": number, "pageSize": limit})
        users, cursor = source_page(data, "projectUserInfoList", number, limit, binding)
        if view == "details":
            if any(not isinstance(row.get("id"), str) or not row["id"] for row in users):
                raise BackendConnectionError("The project user source omitted a user ID.")
        elif any(not isinstance(row.get("name"), str) or not row["name"] for row in users):
            raise BackendConnectionError("The source user list lacks an original user name.")
        if not users and (number - 1) * limit < data["totalCount"]:
            raise BackendConnectionError("The project user source returned an incomplete page.")
        return {"project": project, "users": users if view == "details" else [{"name": row["name"]} for row in users],
                "totalCount": data["totalCount"],
                "nextCursor": cursor,
                "coverage": {"complete": number == 1 and cursor is None}, "provenance": origin}

    def _ops_project_acl(self, api, _operation, request):
        fields(request, ("project", "schema", "table", "action"))
        project = short_name(request.get("project"))
        table = short_name(request.get("table"))
        schema = short_name(request["schema"]) if "schema" in request else None
        action = request.get("action", "select")
        if action not in ("select", "describe"):
            raise ValidationError("Use the select or describe source action.")
        data, origin = api.maxcompute("GetAclAuthInfo", f"/api/v1/projects/{project}/auth", method="POST",
            query={"schemaName": schema, "objectType": "table", "actionType": action}, body=[table])
        rows = response_list(data, "result", 1)
        names = {table, f"{project}.{table}", f"{schema}.{table}", f"{project}.{schema}.{table}"} if schema else {
            table, f"{project}.{table}",
        }
        if (len(rows) != 1 or not isinstance(rows[0].get("objectName"), str)
                or rows[0]["objectName"] not in names or type(rows[0].get("isGranted")) is not bool):
            raise BackendConnectionError("The source did not return a permission result for the exact table.")
        row = rows[0]
        if str(row.get("objectType", "")).lower() != "table" or str(row.get("actionType", "")).lower() != action:
            raise BackendConnectionError("The source returned a different object type or action.")
        return {"target": {"project": project, "schema": schema, "table": table, "action": action},
                "isGranted": row["isGranted"], "coverage": {"subject": "current_principal", "grantPolicyIncluded": False},
                "provenance": origin}

    def _ops_user_permissions(self, api, _operation, request):
        if isinstance(request, dict) and "principals" in request:
            fields(request, ("principals", "detailLevel"))
            principals, level = request["principals"], request.get("detailLevel", "summary")
            if not isinstance(principals, list) or not 1 <= len(principals) <= 100 or level not in ("summary", "full"):
                raise ValidationError("Supply 1 to 100 project/user pairs and a summary or full detail level.")
            pairs = []
            for target in principals:
                fields(target, ("project", "userName"))
                user = source_id(target.get("userName"))
                sql_principal(user)
                pairs.append((short_name(target.get("project")), user))
            return read_permission_batch(pairs, level, lambda target: self._user_permission_document(api, target))
        return self._user_permission_document(api, request)

    @staticmethod
    def _user_permission_document(api, request):
        fields(request, ("project", "userName", "detailLevel"))
        level = request.get("detailLevel", "full")
        if level not in ("summary", "full"):
            raise ValidationError("Use summary or full for detailLevel.")
        project = short_name(request.get("project"))
        user_name = source_id(request.get("userName"))
        action = "ListUserPermissionsByProject"
        path = "/api/v1/projects/user/Permissions"
        envelope = api.read(action, path,
                            query={"projectName": project, "userName": user_name})
        data = envelope.get("userInfoPermission")
        if data is not None and not isinstance(data, dict):
            raise BackendConnectionError("The source returned an invalid project user permission document.")
        result = {
            "target": {"project": project, "userName": user_name},
            "documentStatus": "available" if data is not None else "not_returned",
            "provenance": api.provenance(action, envelope.get("requestId"), service=envelope.get("_provider", "MaxCompute")),
        }
        if "userInfoPermission" in envelope:
            result["permissions"] = data
        return permission_evidence(result, level) if level == "summary" else result

    def _ops_table_grants(self, api, _operation, request):
        fields(request, ("project", "schema", "table"))
        project = short_name(request.get("project"))
        schema = short_name(request["schema"]) if "schema" in request else None
        table = short_name(request.get("table"))
        try:
            grants = self.client.execute_security_query(
                f"SHOW GRANTS ON TABLE `{table}`", project=project, schema=schema, output_json=True,
            )
        except Exception as exc:
            raise translate_odps_error(exc, "show_table_grants") from exc
        if not isinstance(grants, dict):
            raise BackendConnectionError("The source returned no object grants document.")
        return {"target": {"project": project, "schema": schema, "table": table}, "grants": grants,
                "coverage": {"projectPolicyComplete": False, "roleMembershipComplete": False},
                "provenance": api.provenance("SHOW GRANTS ON TABLE", service="MaxCompute FE")}

    def _ops_role_policy(self, api, _operation, request):
        fields(request, ("project", "role"))
        project = short_name(request.get("project"))
        role = path_id(request.get("role"))
        action = "GetRolePolicy"
        path = f"/api/v1/projects/{project}/roles/{quote(role, safe='')}/policy"
        envelope = api.read(action, path)
        policy = envelope.get("data")
        if not isinstance(policy, str):
            raise BackendConnectionError("The source returned no role policy document.")
        return {"target": {"project": project, "role": role}, "policy": policy,
                "provenance": api.provenance(action, envelope.get("requestId"), service=envelope.get("_provider", "MaxCompute"))}

    def _ops_project_audit(self, api, _operation, request):
        fields(request, ("projects", "dimensions", "actionTrailWindow"))
        projects = request.get("projects")
        if not isinstance(projects, list) or not 1 <= len(projects) <= 10:
            raise ValidationError("Supply 1 to 10 explicit project names.")
        projects = [short_name(project) for project in projects]
        if len(set(projects)) != len(projects):
            raise ValidationError("Project names must be distinct.")
        dimensions = request.get("dimensions", list(AUDIT_DIMENSIONS[:-1]))
        if (not isinstance(dimensions, list) or not dimensions
                or any(item not in (*AUDIT_DIMENSIONS, "actionTrail") for item in dimensions)
                or len(set(dimensions)) != len(dimensions)):
            raise ValidationError("Select distinct project audit dimensions.")
        window = None
        if "actionTrail" in dimensions:
            window = audit_window(request.get("actionTrailWindow"))
        elif "actionTrailWindow" in request:
            raise ValidationError("Select the actionTrail audit dimension to supply an event window.")

        def attempt(read):
            try:
                return {"status": "completed", **read()}
            except MaxCError as exc:
                return {"status": "failed", "code": exc.error_code, "source": exc.context}

        def audit_project(project):
            base = f"/api/v1/projects/{project}"

            def inventory(action, path, key):
                data, origin = api.maxcompute(action, base + path)
                rows = data.get(key)
                if not isinstance(rows, list) or any(
                    not isinstance(row, dict) or not isinstance(row.get("name"), str) or not row["name"]
                    for row in rows
                ):
                    raise BackendConnectionError(f"The audit source returned an invalid {key} collection.")
                return {"rows": rows, "provenance": origin}

            def privileged_members(roles):
                if roles.get("status") != "completed":
                    return {"status": "failed", "code": "ROLE_INVENTORY_UNAVAILABLE"}
                rows = {}
                for role in roles["rows"]:
                    name = role["name"]
                    if name.lower() in PRIVILEGED_PROJECT_ROLES:
                        route = f"/roles/{quote(name, safe='')}/users"
                        rows[name] = attempt(lambda: inventory("ListUsersByRole", route, "users"))
                status = "completed" if all(item["status"] == "completed" for item in rows.values()) else "partial"
                return {"status": status, "roles": rows}

            def actiontrail_events():
                snapshot = self.describe_project(project)
                actual_region = snapshot.get("region")
                if not isinstance(actual_region, str) or not re.fullmatch(r"[a-z][a-z0-9-]{0,63}", actual_region):
                    actual_region = None
                created = instant(snapshot.get("creation_time"))
                if snapshot.get("name") != project:
                    reason = "PROJECT_SCOPE_UNVERIFIED"
                    actual_region = None
                elif actual_region is None:
                    reason = "PROJECT_REGION_UNKNOWN"
                elif actual_region != api.region:
                    reason = "PROJECT_REGION_MISMATCH"
                elif created is None:
                    reason = "PROJECT_CREATION_TIME_UNKNOWN"
                elif created > window[0]:
                    reason = "PROJECT_AUDIT_WINDOW_OUTSIDE_LIFETIME"
                else:
                    return read_project_events(self.client.account, api.region, project, window)
                return {
                    "status": "skipped", "code": reason,
                    "scope": {"project": project, "region": api.region, "projectRegion": actual_region},
                }

            roles = None
            entries = {}
            for dimension in dimensions:
                if dimension in ("roles", "privilegedRoleMembers") and roles is None:
                    roles = attempt(lambda: inventory("ListRoles", "/roles", "roles"))
                if dimension == "roles":
                    value = roles
                elif dimension == "privilegedRoleMembers":
                    value = privileged_members(roles)
                elif dimension == "trusted":
                    value = attempt(lambda: self._ops_trusted_projects(api, None, {"project": project}))
                elif dimension == "actionTrail":
                    value = attempt(actiontrail_events)
                elif dimension == "users":
                    value = attempt(lambda: inventory("ListProjectUsers", "/users", "users"))
                else:
                    value = attempt(lambda: inventory("ListTenantRoles", "/tenantRoles", "roles"))
                entries[dimension] = value
            return {"project": project, "dimensions": entries}

        with ThreadPoolExecutor(max_workers=min(len(projects), 4)) as executor:
            results = list(executor.map(audit_project, projects))
        return {"projects": results, "coverage": {"inventoryOnly": True, "pointInTimeSnapshot": False,
                "allDimensionsCompleted": all(
                    evidence["status"] == "completed" for item in results for evidence in item["dimensions"].values()
                )}}

    def _ops_trusted_projects(self, api, _operation, request):
        fields(request, ("project",))
        project = short_name(request.get("project"))
        action = "GetTrustedProjects"
        path = f"/api/v1/projects/{project}/trustedProjects"
        envelope = api.read(action, path)
        data = envelope.get("data")
        if not isinstance(data, list) or not all(isinstance(item, str) and item for item in data):
            raise BackendConnectionError("The source did not return a trusted project list.")
        return {"project": project, "trustedProjects": data,
                "provenance": api.provenance(action, envelope.get("requestId"), service=envelope.get("_provider", "MaxCompute"))}

    def _ops_tunnel_summary(self, api, _operation, request):
        from .tunnel_summary import summarize_tunnel

        fields(request, ("project", "quota", "window", "metric"))
        project = short_name(request["project"]) if "project" in request else None
        quota = quota_ref(request["quota"]) if "quota" in request else None
        if not (project or quota):
            raise ValidationError("Select an exact project and/or Tunnel Quota.")
        start, end = time_window(request.get("window"))
        if start % 60 or end % 60 or end - start < 120:
            raise ValidationError("Use a whole-minute window of at least two minutes.")
        if project:
            self.describe_project(project)
        body = {"groupList": ["project" if project else "quota"]}
        expected_quota = tenant = None
        if project:
            body["project"] = project
        if quota:
            name = quota["name"]
            parent = quota.get("parent")
            if parent:
                exact, _, root_name = self._quota_detail(api, quota, project=project, tunnel=True)
                expected_quota = f"{root_name}#{exact['name']}"
                body["quotaNickname"] = f"{parent['name']}#{name}"
            elif name == "default":
                expected_quota = body["quotaNickname"] = name
                if not project:
                    tenant = str(self.client.default_tenant.tenant_id or "")
                    if not tenant:
                        raise FeatureUnavailableError("The authenticated tenant is required for a shared Tunnel read.")
            else:
                raise ValidationError("A dedicated Tunnel Quota requires its exact parent nickname.")
        metric = request.get("metric")
        if metric == "slot" and ((not project and tenant) or (project and quota and quota.get("parent"))):
            raise ValidationError("The Slot capacity source requires a project for shared Quotas and a quota-only scope for dedicated Quotas.")
        return summarize_tunnel(
            api, metric, body, start, end, expected_quota=expected_quota, tenant=tenant,
            target={key: value for key, value in (("project", project), ("quota", quota)) if value is not None},
            window=request["window"],
        )

    def _ops_metrics(self, api, operation, request):
        compute = operation == "quota_metrics_query"
        extra = ("aggregation", "interval", "threshold") if compute else ()
        fields(request, ("project", "quota", "scope", "window", "metrics", "grain", "filters", "summary", *extra))
        job = operation == "job_metrics_query"
        tunnel = operation == "tunnel_metrics_query"
        if "summary" in request and (job or type(request["summary"]) is not bool):
            raise ValidationError("Summary must be a boolean and is available for compute Quota and Tunnel metrics.")
        summary = request.get("summary", False)
        shared_tenant = None
        strategy, interval, threshold = job_observation.metric_options(request) if compute else ("max", None, None)
        start, end = time_window(request.get("window"), max_days=3 if interval or request.get("grain") == "minute" else 7)
        project = short_name(request["project"]) if "project" in request else None
        quota = quota_ref(request["quota"]) if "quota" in request else None
        if job:
            if request.get("scope") not in (None, "principal") or bool(request.get("scope")) == bool(project or quota):
                raise ValidationError("Select explicit principal scope or a project/Quota target.")
            choices = set(JOB_METRICS)
            if quota and (quota.get("level") or quota.get("parent") or quota_internal_name(quota["name"])):
                quota = self._quota_nickname(self._quota_fe(api, quota, project=project))
        else:
            if quota is None:
                raise ValidationError("Select an exact Quota.")
            choices = TUNNEL_METRICS if tunnel else {"cpu", "memory"}
            if tunnel and request.get("filters") is not None:
                project = short_name(fields(request["filters"], ("project",)).get("project"))
            if (start % 60 or end % 60 or end - start < 120 or
                    (tunnel and request.get("grain") != "timeseries") or
                    (not tunnel and request.get("grain") not in (None, "minute"))):
                raise ValidationError("Use a supported grain and whole-minute window for Quota or Tunnel metrics.")
            if tunnel and not quota.get("parent"):
                if quota["name"] != "default":
                    raise ValidationError("A shared Tunnel Quota must use the default target.")
                if project:
                    self.describe_project(project)
                else:
                    tenant_id = self.client.default_tenant.tenant_id
                    if not tenant_id:
                        raise FeatureUnavailableError("The authenticated tenant is required for a shared Tunnel read.")
                    shared_tenant = str(tenant_id)
            else:
                exact, _, root_name = self._quota_detail(api, quota, project=project, tunnel=tunnel)
                if not tunnel and "nickName" in exact:
                    quota = {"name": path_id(exact["nickName"])}
                    if root_name is not None:
                        quota["parent"] = {"name": path_id(root_name)}
        selected = request.get("metrics")
        if (not isinstance(selected, list) or not 1 <= len(selected) <= 8 or
                not all(isinstance(item, str) for item in selected) or len(set(selected)) != len(selected)
                or set(selected) - choices):
            raise ValidationError("Select distinct supported metrics for this source.")
        if shared_tenant and "slot_max" in selected:
            raise ValidationError("Shared Tunnel slot_max requires an explicit project.")
        series = []
        sources = []
        metrics = []
        omitted = 0
        point_count = 0
        for item in selected:
            if job:
                metric, aggregation = JOB_METRICS[item]
                body = {"metric": metric, "type": aggregation}
                if project:
                    body["project"] = [project]
                if quota:
                    body["quota"] = [quota["name"]]
                data, origin = api.maxcompute("ListJobMetric", "/api/v1/jobs/metric", method="POST", body=body,
                                              query={"startTime": start, "endTime": end})
            else:
                name = quota["name"]
                parent = quota.get("parent")
                if tunnel:
                    source_name = f"{root_name}#{exact['name']}" if parent else name
                    if parent and project and item == "slot_max":
                        raise ValidationError("slot_max cannot be filtered by project for a dedicated Tunnel Quota.")
                    nickname = f"{parent['name']}#{name}" if parent else name
                    body = {"quotaNickname": nickname, "groupList": ["quota"]}
                    if project:
                        body.update(project=project, groupList=["quota", "project"])
                    category, action = "tunnel", "QueryTunnelMetric"
                else:
                    body = {"nickname": parent["name"] if parent else name}
                    if parent:
                        body["subQuotaNickname"] = name
                    if interval:
                        body["interval"] = interval
                    category, action = "quota", "QueryQuotaMetric"
                data, origin = api.maxcompute(action, f"/api/v1/observations/{category}/{item}", method="POST", body=body,
                                              query={"startTime": start, "endTime": end - 1, "strategy": strategy})
                metric = item
            if (data.get("name") != metric or type(data.get("period")) is not int or data["period"] <= 0
                    or job and data.get("category") != "job" or not job and data["period"] not in {60, 300, 900, 1800}
                    or interval and data["period"] != interval):
                raise BackendConnectionError("Metric identity or sampling period differs from the request.")
            units = set()
            job_series = []
            for row in response_list(data, "metrics", 16 if job else 32):
                points = row.get("values")
                labels = row.get("metric")
                if not isinstance(labels, dict) or not isinstance(points, list) or len(points) > (2048 if job else 8192) or not all(
                    isinstance(point, list) and len(point) == 2 and
                    all(type(value) in (int, float) and math.isfinite(value) for value in point) for point in points
                ):
                    raise BackendConnectionError("The source returned an invalid metric series.")
                point_count += len(points)
                if point_count > (4096 if job else 16384):
                    raise BackendConnectionError("The source returned too many metric samples.")
                unit = labels.get("unit")
                inside = [point for point in points if start <= point[0] < end]
                if job:
                    if labels.get("type") != aggregation or "group" in labels or (
                        unit is not None and (not isinstance(unit, str) or len(unit) > 128)
                    ) or any(point[0] <= start - data["period"] or point[0] >= end + data["period"] for point in points):
                        raise BackendConnectionError("The source returned a different aggregation or time window.")
                    if unit is not None:
                        units.add(unit)
                    omitted += len(points) - len(inside)
                    job_series.append({"unit": unit, "values": inside})
                else:
                    kind = item if tunnel else labels.get("type")
                    if (not isinstance(kind, str) or not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", kind)
                            or tunnel and (labels.get("quota") != source_name or project and labels.get("project") != project
                                or shared_tenant and (str(labels.get("tenant") or "") != shared_tenant
                                    or labels.get("region") != api.region))
                            or not tunnel and unit not in (None, "Core" if item == "cpu" else "GB")
                            or len(inside) != len(points) or any(stamp != int(stamp) or value < 0 for stamp, value in inside)
                            or any(left[0] >= right[0] for left, right in zip(inside, inside[1:]))):
                        raise BackendConnectionError("The metric series does not verify the requested target, unit or time window.")
                    samples = [[int(stamp), value] for stamp, value in inside]
                    value = {"metric": kind, "unit": None if tunnel else unit, "periodSeconds": data["period"],
                             **({"sourceMetric": item} if not tunnel else {}),
                             **({"labels": {"project": project}} if tunnel and project else {})}
                    if summary:
                        value["sampleSummary"] = {
                            "count": len(samples), "first": samples[0] if samples else None,
                            "last": samples[-1] if samples else None,
                            "min": min(samples, key=lambda point: point[1]) if samples else None,
                            "max": max(samples, key=lambda point: point[1]) if samples else None,
                            "bucketAggregation": strategy, "timestampUnit": "unix_seconds",
                        }
                        if compute:
                            value["statistics"] = job_observation.statistics(
                                samples, data["period"], start, end, threshold)
                    else:
                        value["samples"] = samples
                    if compute:
                        value["bucketAggregation"] = strategy
                    series.append(value)
            if job:
                if len(units) > 1:
                    raise BackendConnectionError("The series returned conflicting units for one metric.")
                metrics.append({"name": item, "unit": next(iter(units), None), "aggregation": aggregation, "sourceMetric": metric})
                series.append({"name": item, "periodSeconds": data["period"], "series": job_series})
            sources.append(origin)
        target = {"project": project, "quota": quota, "scope": request.get("scope")} if job else quota
        result = {
            "target": target, "window": request["window"], "seriesOrRows" if job else "series": series,
            "provenance": {**sources[0], "requestIds": [source.get("requestId") for source in sources]},
            "coverage": {"complete": False, "bucketMayCrossRequestedWindow": True,
                         "sourceMayFillMissingPointsWithZero": True, "omittedBoundaryPoints": omitted},
        }
        if summary:
            result["representation"] = "sample_summary"
        if job:
            result.update(metrics=metrics, denominator=None)
        elif project and not tunnel:
            result["authorizationScope"] = {"project": project, "metricScope": "quota-wide"}
        return result

    def _ops_billing(self, api, operation, request):
        if operation in ("billing_charges_query", "billing_daily_summary"):
            by_date = operation == "billing_daily_summary"
            fields(request, ("scope", "window", "groupBy", "topN") if by_date
                   else ("scope", "window", "basis", "grain", "groupBy", "page"))
            grain = "daily_summary" if by_date else request.get("grain", "summary")
            group = request.get("groupBy", ["fee_item"])
            if group not in ([["fee_item"], ["project"]] if by_date else [["fee_item"]]):
                raise ValidationError("Select one supported source billing grouping.")
            if not by_date and (request.get("basis", "list_price_estimate") != "list_price_estimate"
                                or grain not in ("summary", "daily") or grain == "summary" and "page" in request):
                raise ValidationError("Select list-price estimates grouped by fee item.")
            target = fields(request.get("scope"), ("kind", "name"))
            if target.get("kind") == "source_project_id":
                project = source_id(target.get("name"))
            elif target == {"kind": "principal"}:
                project = None
            else:
                raise ValidationError("Select an exact billing project ID or explicit principal scope.")
            zone = configured_timezone()
            window = fields(request.get("window"), ("start", "end", "timezone", "interval"))
            if zone is None:
                raise FeatureUnavailableError("Set TIMEZONE to the billing source's IANA time zone.")
            if window.get("timezone") not in (None, zone.key):
                raise ValidationError("Billing window.timezone must match TIMEZONE.")
            start, end = time_window(dict(window, timezone=zone.key), max_days=32)
            if any(datetime.fromtimestamp(value, zone).time() != time() for value in (start, end)):
                raise ValidationError("Specify complete days in the source billing timezone.")
            body = {"startDate": start * 1000, "endDate": end * 1000 - 1, "statsType": group[0].upper()}
            if project is not None:
                body["projectNames"] = [project]
            result = {
                "scope": target, "basis": "list_price_estimate", "window": dict(window, timezone=zone.key),
                "grain": grain, "coverage": {"complete": False},
            }
            if by_date:
                top = request.get("topN")
                if "topN" in request:
                    if type(top) is not int or not 1 <= top <= 100:
                        raise ValidationError("Use an integer topN from 1 to 100.")
                    body["topN"] = top
                action = "SumBillsByDate"
                reply = api.read(action, "/api/v1/bills/sumByDate", method="POST", body=body)
                origin = api.provenance(action, reply.get("requestId"), service="MaxCompute")
                days = response_list({"days": reply.get("data")}, "days", 32)
                first, last = (datetime.fromtimestamp(value, zone).strftime("%Y%m%d") for value in (start, end))
                seen = set()
                entries = []
                for row in days:
                    day = snapshot_date(row.get("dateTime"))
                    if day in seen or not first <= day < last:
                        raise BackendConnectionError("The billing source returned an out-of-scope date.", context=origin)
                    seen.add(day)
                    items = row.get("itemBills")
                    if items is not None:
                        items = [{key: item[key] for key in ("itemName", "cost", "currency", "percentage") if key in item}
                                 for item in response_list({"items": items}, "items", 512)]
                    entries.append({"dateTime": day, "cost": row.get("cost"), "currency": row.get("currency"),
                                    "itemBills": items})
                return {**result, "groupBy": group, "days": entries, "provenance": origin,
                        "coverage": {"complete": True, "groupDetailComplete": top is None}}
            if grain == "daily":
                number, limit, binding = numbered_page(request.get("page"),
                    [operation, api.region, target, start, end, grain])
                body.update(pageNumber=number, pageSize=limit)
                data, origin = api.maxcompute("SumDailyBillsByItem", "/api/v1/dailyBills/sumByItem", method="POST", body=body)
                entries, cursor = source_page(data, "itemSummaryBills", number, limit, binding)
                return {**result, "amounts": entries, "nextCursor": cursor, "provenance": origin}
            data, origin = api.maxcompute("SumBills", "/api/v1/bills/sum", method="POST", body=body)
            entries = response_list({"itemBills": data.get("itemBills") or []}, "itemBills", 512)
            return {**result, "amounts": [
                {"feeItem": row.get("itemName"), "amount": row.get("cost"), "currency": row.get("currency")}
                for row in entries], "totalCost": data.get("totalCost"), "currency": data.get("currency"), "provenance": origin}

        fields(request, ("kind", "billingCycle", "instanceId", "recordId", "billingDate", "page"))
        kind = request.get("kind")
        instance = kind == "instance"
        if kind not in {"instance", "settlement"}:
            raise ValidationError("Choose instance or settlement billing.")
        key = "instanceId" if instance else "recordId"
        other = "recordId" if instance else "instanceId"
        if other in request or not instance and "billingDate" in request:
            raise ValidationError("Select the exact identifier for the requested billing operation.")
        identifier = source_id(request.get(key))
        cycle = request.get("billingCycle")
        if not isinstance(cycle, str) or not re.fullmatch(r"\d{4}-(?:0[1-9]|1[0-2])", cycle):
            raise ValidationError("Specify a billing cycle as YYYY-MM.")
        billing_date = request.get("billingDate")
        if billing_date is not None:
            try:
                day = date.fromisoformat(billing_date)
                if not billing_date.startswith(cycle + "-") or billing_date != day.isoformat():
                    raise ValueError("billing date changed scope")
            except (TypeError, ValueError) as exc:
                raise ValidationError("The billing date must be a day in the original billing cycle.") from exc
        pip_code = os.environ.get("MAXC_BSS_PIP_CODE")
        if not pip_code:
            raise FeatureUnavailableError("Configure the source MaxCompute billing product code for this deployment.")
        owner = self.semantic_namespace()
        limit, cursor = page(request.get("page"))
        scope = [operation, owner, pip_code, kind, identifier, cycle, billing_date, limit]
        token, state = source_continuation(cursor, scope)
        if state is not None and (instance or state != SETTLEMENT_PRODUCT_PAGE):
            raise ValidationError("Use the source continuation from the same billing lookup.")
        params = {"BillOwnerId": owner, "BillingCycle": cycle, "MaxResults": limit, "NextToken": token}
        product_params = {**params, "ProductCode": pip_code, "IsHideZeroCharge": False}
        action = "DescribeInstanceBill" if instance else "QuerySettleBill"

        def read_page(query):
            response = api.read(action, "/", service="bss", method="POST", query=query)
            data = response.get("Data")
            if not isinstance(data, dict) or data.get("BillingCycle") != cycle:
                raise BackendConnectionError("The billing source did not identify the requested cycle.")
            items = data.get("Items")
            if isinstance(items, dict):
                items = items.get("Item")
            return response_list({"entries": items}, "entries", limit), data.get("NextToken"), response.get("RequestId")

        if instance:
            params.update(InstanceID=identifier, PipCode=pip_code, IsBillingItem=True,
                          Granularity="DAILY" if billing_date else "MONTHLY", BillingDate=billing_date)
        elif state is None:
            params["RecordID"] = identifier
        rows, next_token, request_id = read_page(product_params if state else params)
        # Some BSS records appear on product pages even when the exact lookup is empty.
        if not instance and cursor is None and not rows and next_token in (None, ""):
            rows, next_token, request_id = read_page(product_params)
            state = SETTLEMENT_PRODUCT_PAGE
        if state:
            rows = [row for row in rows if row.get("RecordID") == identifier and row.get("PipCode") == pip_code
                    and str(row.get("OwnerID")) == owner]

        entries = []
        amount_fields = {
            "original": "PretaxGrossAmount", "discount": "InvoiceDiscount", "payable": "PretaxAmount",
            "payment": "PaymentAmount", "cash": "CashAmount", "outstanding": "OutstandingAmount",
            "coupon": "DeductedByCoupons", "cashCoupon": "DeductedByCashCoupons",
            "prepaidCard": "DeductedByPrepaidCard", "adjustment": "AdjustAmount",
        }
        for row in rows:
            wire_key = "InstanceID" if instance else "RecordID"
            if (row.get("PipCode") != pip_code or row.get(wire_key) != identifier
                    or row.get("OwnerID") is not None and str(row["OwnerID"]) != owner
                    or billing_date and row.get("BillingDate") != billing_date or not row.get("Currency")):
                raise BackendConnectionError("The billing source returned an out-of-scope entry.")
            entries.append({
                key: identifier, "currency": row["Currency"], "billingDate": row.get("BillingDate"),
                "status": row.get("Status"), "billingItem": row.get("BillingItem"),
                "amounts": {name: None if row.get(field) is None else str(row[field]) for name, field in amount_fields.items()},
            })
        return {
            "basis": "instance_bill" if instance else "settlement_bill",
            "target": {"kind": kind, key: identifier, "billingCycle": cycle, "billingDate": billing_date},
            "entries": entries, "nextCursor": self._ops_next_token(next_token, token, scope, state=state),
            "coverage": {"complete": False},
            "provenance": api.provenance(action, request_id, service="BSS OpenAPI"),
        }

    @staticmethod
    def _ops_next_token(value, previous, scope, *, state=None):
        if value in (None, ""):
            return None
        if not isinstance(value, str) or len(value) > 4096 or value == previous:
            raise BackendConnectionError("The source returned an invalid or repeated continuation.")
        return source_cursor(value, scope, state=state)

    def _ops_storage(self, api, operation, request):
        usage = operation == "storage_usage_query"
        fields(request, ("scope", "date", "level", "metrics", "grain", "page") if usage else ("scope", "page"))
        scope = fields(request.get("scope"), ("kind", "project", "schema", "name") if usage else ("kind", "project", "name"))
        kind = scope.get("kind")
        scope_date = request.get("date")
        if usage:
            scope_date = snapshot_date(scope_date)
            level = "tenant" if kind == "principal" else "table"
            if (request.get("level", level) != level
                    or request.get("grain", "snapshot") != "snapshot" or request.get("metrics", ["size"]) != ["size"]):
                raise ValidationError("Select a dated storage size snapshot in the requested scope.")
            if kind == "project" and set(scope) == {"kind", "name"}:
                limit, cursor = page(request.get("page"), default=50)
                return rank_project_storage(self, api, short_name(scope["name"]), scope_date, limit, cursor)
            if scope == {"kind": "principal"} and "page" not in request:
                data, origin = api.maxcompute("GetStorageSizeSummary", "/api/v1/observations/analysis/storage/size",
                                              query={"date": scope_date})
                if data.get("date") != scope_date or not isinstance(data.get("value"), dict) or not isinstance(data.get("unit"), dict):
                    raise BackendConnectionError("The source storage size summary did not match the requested date or units.")
                return {"scope": scope, "date": scope_date, "summary": data, "provenance": origin}
        elif kind == "project" and set(scope) == {"kind", "name"} and "page" not in request:
            project = short_name(scope["name"])
            action = "GetStorageSuggestionSummaryByProject"
            data, origin = api.maxcompute(action, f"/api/v1/observations/analysis/storage/cost/{project}/summary")
            try:
                source_date = snapshot_date(data.get("date"))
            except ValidationError as exc:
                raise BackendConnectionError("The storage recommendation summary lacks a valid source date.") from exc
            # TopConsole returns the dated DTO without a list when no project summary exists.
            summary_present = "storageCostInfoList" in data
            rows = response_list(data, "storageCostInfoList", 512) if summary_present else []
            if any(row.get("project") not in (None, project) for row in rows):
                raise BackendConnectionError("The storage recommendation summary returned another project.")
            return {
                "scope": scope, "date": source_date, "summary": rows,
                "summaryStatus": "available" if summary_present else "not_returned",
                "provenance": origin,
            }
        if kind == "schema" and set(scope) == {"kind", "project", "name"}:
            project, schema = short_name(scope["project"]), short_name(scope["name"])
            table = None
        elif usage and kind == "table":
            project, table = short_name(scope.get("project")), short_name(scope.get("name"))
            schema = short_name(scope["schema"]) if "schema" in scope else None
        else:
            raise ValidationError("Select an explicit storage scope and its exact resource identifiers.")
        limit, cursor = page(request.get("page"), default=50 if usage else 20)
        binding = [operation, api.region, project, schema, scope_date, limit]
        if table:
            binding.append(table)
        expected_snapshot = None
        if usage:
            number = collection_offset(cursor, binding) if cursor else 1
        else:
            previous = source_token(cursor, binding)
            if previous:
                match = re.fullmatch(r"(\d{8}):([1-9]\d{0,5})", previous)
                if match is None:
                    raise ValidationError("Use a storage recommendation cursor from the previous snapshot page.")
                expected_snapshot, number = match.group(1), int(match.group(2))
            else:
                number = 1
        if usage:
            action = "ListStorageTablesInfo"
            query = {"date": scope_date, "schema": schema, "recentDays": 1, "orderColumn": "totalStorage",
                     "ascOrder": False, "pageSize": limit, "pageNumber": number}
            if table:
                query["tablePrefix"] = table
            data, origin = api.maxcompute(action, f"/api/v1/observations/analysis/storage/projects/{project}/tablesInfo",
                                          query=query)
            if data.get("date") != scope_date:
                raise BackendConnectionError("The source snapshot date does not match the request.")
            rows = response_list(data, "storageTableInfoList", limit)
            continuation = next_page(data, rows, number, limit, binding)
            exact_rows = [row for row in rows if row.get("tableName") == table] if table else rows
            return {
                "scope": scope, "date": scope_date, "objectsOrSeries": [{
                    "ref": {"kind": "table", "project": project, "name": row.get("tableName"),
                            **({"schema": schema} if schema else {})},
                    "size": {"value": row.get("totalStorage"), "unit": row.get("totalStorageUnit")},
                    "storageType": row.get("storageType"),
                } for row in exact_rows],
                "nextCursor": None if table and exact_rows else continuation,
                "coverage": {"complete": bool(table and exact_rows),
                             "sourceTotal": data.get("totalCount") if rows and not table else None},
                "provenance": origin,
            }
        action = "GetStorageSuggestionByProject"
        data, origin = api.maxcompute(action, f"/api/v1/observations/analysis/storage/cost/{project}/info",
                                      query={"schema": schema, "pageSize": limit, "pageNumber": number})
        snapshot = data.get("date")
        if not isinstance(snapshot, str) or not re.fullmatch(r"\d{8}", snapshot) or (
            expected_snapshot is not None and expected_snapshot != snapshot
        ):
            raise BackendConnectionError("The recommendation snapshot changed during pagination.")
        rows = response_list(data, "storageSuggestionInfoList", limit)
        more = next_page(data, rows, number, limit, binding)
        return {
            "target": {"project": project, "schema": schema}, "date": snapshot, "recommendations": rows,
            "nextCursor": source_cursor(f"{snapshot}:{number + 1}", binding) if more else None,
            "coverage": {"complete": False}, "provenance": origin,
        }

    def _ops_auto_cluster(self, api, operation, request):
        suggestions = operation == "auto_cluster_recommendations_list"
        fields(request, ("project", "page", "date") if suggestions
               else ("project", "scope", "page", "table", "timeBasis", "sortField", "order"))
        if not suggestions and request.get("scope") == "principal" and "project" not in request:
            project, target = None, {"scope": "principal"}
        elif "scope" not in request:
            project = short_name(request.get("project"))
            target = {"project": project}
        else:
            raise ValidationError("Select an exact project or explicit principal inventory.")
        filters = {name: request[name] for name in ("table", "timeBasis", "sortField", "order") if name in request}
        if "table" in filters:
            if not project:
                raise ValidationError("Specify a project when filtering auto-cluster tables.")
            short_name(filters["table"])
        if "sortField" in filters:
            path_id(filters["sortField"])
        if filters.get("timeBasis", "fixed_window") not in ("fixed_window", "since_created"):
            raise ValidationError("Select a fixed window or since-created auto-cluster inventory.")
        if "order" in filters and filters["order"] not in ("asc", "desc"):
            raise ValidationError("Select ascending or descending auto-cluster order.")
        target.update(filters)
        requested_date = snapshot_date(request["date"]) if "date" in request else None
        binding_scope = [operation, api.region, project] + ([requested_date] if suggestions else [])
        if filters:
            binding_scope.append(filters)
        number, limit, binding = numbered_page(request.get("page"), binding_scope)
        action = "ListAutoClusterSuggestionByProject" if suggestions else "ListAutoClusterInfo"
        if project and not suggestions:
            action += "ByProject"
        path = f"/api/v1/projects/{project}/autoCluster" if project else "/api/v1/projects/autoCluster"
        query = {"pageNumber": number, "pageSize": limit}
        if suggestions:
            query["date"] = requested_date
        else:
            query["sinceCreated"] = filters.get("timeBasis") == "since_created"
            query.update({name: filters[name] for name in ("table", "sortField") if name in filters})
            if "order" in filters:
                query["order"] = filters["order"] == "asc"
        data, origin = api.maxcompute(action, f"{path}/{'suggestion' if suggestions else 'info'}", query=query)
        rows, cursor = source_page(data, "autoClusterList", number, limit, binding)
        if any(not row.get("project") or not row.get("table") or project and row.get("project") != project for row in rows):
            raise BackendConnectionError("The source returned an auto-cluster object outside the requested scope.")
        return {
            "target": target, ("recommendations" if suggestions else "tables"): rows,
            "nextCursor": cursor,
            "coverage": {"complete": False}, "provenance": origin,
        }

    def _ops_materialized_views(self, api, operation, request):
        if operation == "mv_recommendation_utility_get":
            fields(request, ("project",))
            project = short_name(request.get("project"))
            receipt = read_details(api, "mv_details_get", {"section": "recommendation-utility", "project": project})
            data, origin = receipt["value"], receipt["provenance"]
            if data is not None and (not isinstance(data, dict) or data.get("projectName") != project):
                raise BackendConnectionError(
                    "The recommendation utility did not identify the requested project.", context=origin,
                )
            return {"project": project, "estimatedUtility": data, "provenance": origin}

        recommendation = operation == "mv_recommendations_list"
        fields(request, ("project", "scope", "from", "to", "page") if recommendation else ("project", "page"))
        if recommendation and request.get("scope") == "principal" and "project" not in request:
            action, path = "ListMvRecommendations", "/api/v2/mvRecommendations/projects"
            project, target = None, {"scope": "principal"}
        elif "scope" not in request:
            project = short_name(request.get("project"))
            target = {"project": project}
            if recommendation:
                action, path = "ListProjectMvRecommendations", f"/api/v2/projects/{project}/mvRecommendations"
            else:
                action, path = "ListMaterializedViews", f"/api/v2/projects/{project}/materializedViews"
        else:
            raise ValidationError("Select an exact project or explicit principal recommendation scope.")
        dates = {}
        for field in ("from", "to"):
            if field in request:
                value = request[field]
                if isinstance(value, str) and re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
                    value = value.replace("-", "")
                dates[field] = snapshot_date(value)
        if "from" in dates and "to" in dates and dates["from"] > dates["to"]:
            raise ValidationError("The recommendation start day must not follow the end day.")
        scope = [operation, api.region, project]
        if dates:
            scope.append(dates)
        number, limit, binding = numbered_page(request.get("page"), scope)
        query = {"pageNumber": number, "pageSize": limit, **dates}
        data, origin = api.maxcompute(action, path, query=query)
        key = "mvRecommendationList" if recommendation else "materializedViewList"
        rows, cursor = source_page(data, key, number, limit, binding)
        if recommendation:
            if len(rows) != min(limit, max(0, data["totalCount"] - (number - 1) * limit)):
                raise BackendConnectionError("The source returned an incomplete recommendation page.")
            if any(not row.get("id") or project and row.get("projectLocated") not in (None, "", project)
                   for row in rows):
                raise BackendConnectionError("The source returned an invalid or out-of-scope recommendation.")
        elif any(row.get("project") != project or not row.get("name") for row in rows):
            raise BackendConnectionError("The source returned a materialized view outside the requested project.")
        return {"target": {**target, **dates}, ("recommendations" if recommendation else "views"): rows, "nextCursor": cursor,
                "coverage": {"complete": number == 1 and cursor is None}, "provenance": origin}

    def _ops_periodic(self, api, operation, request):
        listing = operation == "periodic_tasks_list"
        runs = operation == "periodic_task_job_list"
        allowed = ["project", "schema", "page"] if listing else ["project", "schema", "name"]
        if listing:
            allowed.append("taskNamePrefix")
        if runs:
            allowed.extend(("window", "page"))
        if listing or runs:
            allowed.extend(("status", "sortField", "order"))
        fields(request, allowed)
        project = short_name(request.get("project"))
        schema = short_name(request["schema"]) if "schema" in request else None
        name = None if listing else path_id(request.get("name"))
        target = {"project": project, **({"schema": schema} if schema is not None else {})}
        path = f"/api/v1/projects/{project}/periodicTasks"
        if name is not None:
            target["name"] = name
            path += f"/{quote(name, safe='')}"
        if not listing and not runs:
            query = {"schema": schema} if schema is not None else {}
            data, origin = api.maxcompute("GetPeriodicTask", path, query=query)
            if data.get("name") != name:
                raise BackendConnectionError("The source returned a different periodic task.")
            return {"target": target, "task": data, "provenance": origin, "coverage": {"complete": False}}
        limit, cursor = page(request.get("page"))
        window = request.get("window")
        filters = {key: request[key] for key in ("taskNamePrefix", "status", "sortField", "order") if key in request}
        if "taskNamePrefix" in filters and (
            not isinstance(filters["taskNamePrefix"], str) or not re.fullmatch(r"[A-Za-z0-9_]{1,255}", filters["taskNamePrefix"])
        ):
            raise ValidationError("Use a task name prefix containing only letters, numbers and underscores.")
        statuses = ("active", "paused") if listing else ("submitted", "failed", "terminated", "cancelled")
        sort_fields = ("createTime", "lastModifiedTime") if listing else ("submittedAtTime", "endAtTime")
        for key, choices in (("status", statuses), ("sortField", sort_fields), ("order", ("asc", "desc"))):
            if key in filters:
                value = filters[key]
                match = next((choice for choice in choices if isinstance(value, str) and value.casefold() == choice.casefold()), None)
                if match is None:
                    raise ValidationError(f"Use a supported periodic task {key}: {', '.join(choices)}.")
                filters[key] = match
        if "order" in filters and "sortField" not in filters:
            raise ValidationError("Specify a sortField to set periodic task order.")
        binding = [operation, api.region, target, window, limit]
        if filters:
            binding.append(filters)
        query = {"maxItem": limit, **filters}
        if "order" in filters:
            query["order"] = filters["order"] == "asc"
        if schema is not None:
            query["schema"] = schema
        if runs:
            start, end = time_window(window, max_days=15)
            if window_uses_timezone_default(window):
                binding.extend((start, end))
            query.update(startTime=start, endTime=end - 1)
            path += "/jobs"
        marker = source_token(cursor, binding)
        query["marker"] = marker
        action = "ListPeriodicTasks" if listing else "ListPeriodicTaskJobs"
        data, origin = api.maxcompute(action, path, query=query)
        rows = response_list(data, "dataList", limit)
        if runs:
            for row in rows:
                submitted = row.get("submittedAtTime")
                if not row.get("instId") or submitted not in (None, 0) and (
                    type(submitted) is not int or not start <= submitted < end
                ):
                    raise BackendConnectionError("A periodic task run fell outside the requested window.")
        return {
            "target": target, "window": window, "tasks" if listing else "jobs": rows,
            **({"filters": filters} if filters else {}),
            "nextCursor": self._ops_next_token(data.get("marker"), marker, binding),
            "coverage": {"complete": False}, "provenance": origin,
        }
