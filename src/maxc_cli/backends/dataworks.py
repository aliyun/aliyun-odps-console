"""DataWorks metadata and development RPCs. Never reuse the MaxCompute POP host."""

import os
import re

from ..exceptions import (
    BackendConnectionError,
    FeatureUnavailableError,
    PermissionDeniedError,
    ValidationError,
)
from .endpoints import validated_host
from .openapi import SignedOpenAPI

_GET = {"ListProjectsOfMember", "GetTaskInstanceLog", "GetTaskInstance", "ListUpstreamTaskInstances", "ListDownstreamTaskInstances"}
_FORM = {"GetBaselineStatus", "ListProjects", "ListTasks", "ListTaskInstances"}
_PUBLIC_2020 = {"GetBaseline", "GetBaselineStatus", "GetProject", "GetMetaTableLineage", "GetMetaTableOutput", "GetMetaColumnLineage"}
_READS = _GET | _FORM | _PUBLIC_2020 | {"ListDataQualityScans", "ListDataQualityScanRuns", "GetDataQualityScanRun"}


def _endpoint(region, internal):
    configured = os.environ.get("MAXCOMPUTE_DATAWORKS_ENDPOINT")
    if internal and not configured:
        raise FeatureUnavailableError(
            "Internal DataWorks needs an explicitly configured OpenAPI endpoint.",
            suggestion="Set MAXCOMPUTE_DATAWORKS_ENDPOINT to your approved internal DataWorks host.",
        )
    if not internal and (not region or not re.fullmatch(r"[a-z][a-z0-9-]{1,62}", region)):
        raise FeatureUnavailableError("Configure the public DataWorks region using auth.region_name or default_region.")
    if configured:
        return validated_host(configured, "DataWorks OpenAPI")
    if region in {"cn-huhehaote", "cn-qingdao"}:
        return "dataworks.aliyuncs.com"
    return f"dataworks.{region}.aliyuncs.com"


class DataWorksRequests:
    """One invocation's request trace and internal account pacing, across API versions."""

    def __init__(self, internal, clock):
        self.internal = internal
        self.clock = clock
        self.sources = []
        self._next_request = 0.0

    def call(self, api, action, *, query=None, form=None, method="GET", write=False):
        if self.internal:
            delay = self._next_request - self.clock.monotonic()
            if delay > 0:
                self.clock.sleep(delay)
        try:
            result = api.request(
                action,
                "/",
                method=method,
                query=query,
                body=form,
                write=write,
                binary=False,
                request_body_type="formData",
                decimal_text=False,
            )
        finally:
            if self.internal:
                self._next_request = self.clock.monotonic() + 1.1
        source = api.provenance(
            action, result.get("requestId") or result.get("RequestId"), service=api.service
        )
        self.sources.append(dict(source, version=api.version))
        return result


def check_output(row, query, source, *, internal):
    """The public service can omit the literal default schema in an output echo."""
    guid = query["TableGuid"]
    parts = guid.split(".")
    valid = row.get("TableGuid") == guid
    if not internal and len(parts) == 4 and parts[2] == "default":
        valid |= row.get("TableGuid") == ".".join((parts[0], parts[1], parts[3]))
    task = row.get("TaskId")
    if not valid or not task or ("TaskId" in query and str(task) != str(query["TaskId"])):
        raise BackendConnectionError(
            "DataWorks output did not match the requested table or task.", context=source
        )


class DataWorksOpenAPI(SignedOpenAPI):
    def __init__(self, connection, *, internal, action=None):
        region = connection.region_name
        endpoint = _endpoint(region, internal)
        public_version = "2020-05-18" if action is None or action in _PUBLIC_2020 else "2024-05-18"
        super().__init__(connection.openapi_account(), region, service="DataWorks", endpoint=endpoint,
                         version="2020-09-18" if internal else public_version, style="RPC")

    def _validate_response(self, action, payload, request_id):
        if isinstance(payload, dict):
            status = payload.get("HttpStatusCode")
            code = payload.get("ErrorCode")
            if (payload.get("Success", True) is not True or code or
                    (status is not None and str(status) != "200")):
                context = self.provenance(action, request_id, service=self.service)
                if isinstance(code, (int, str)) and re.fullmatch(r"[A-Za-z0-9_.-]{1,128}", str(code)):
                    context["sourceCode"] = str(code)
                if re.fullmatch(r"[1-5][0-9]{2}", str(status)):
                    context["httpStatus"] = int(status)
                message = payload.get("ErrorMessage")
                if isinstance(message, str) and not re.search(
                    r"(?i)access.?key|credential|secret|password|signature|token|authorization|bearer|https?://", message
                ):
                    context["sourceMessage"] = " ".join(message.split())[:512]
                if (str(status) in {"401", "403"} or code in ("Forbidden", "AccessDenied", "NoPermission")
                        or message == "ResourceNotAuthorized.Api"):
                    raise PermissionDeniedError(
                        "DataWorks denied the request. Check API and resource permissions for the active identity.",
                        context=context,
                    )
                if str(status) == "400":
                    raise ValidationError("DataWorks rejected the request.", context=context)
                raise BackendConnectionError("DataWorks rejected the request.", context=context)
        super()._validate_response(action, payload, request_id)

    def read(self, action, params):
        if action not in _READS:
            raise ValidationError("Unsupported DataWorks read.")
        form = action in _FORM
        payload = self.request(action, "/", method="GET" if action in _GET else "POST",
                               query=None if form else params, body=params if form else None, write=False,
                               binary=False, request_body_type="formData", decimal_text=False)
        source = self.provenance(action, payload.get("requestId"), service=self.service)
        source["version"] = self.version
        return payload, source

    def read_page(self, action, query):
        payload, source = self.read(action, query)
        data = payload.get("Data")
        records = data.get("DataEntityList") if isinstance(data, dict) else None
        if not isinstance(records, list) or not all(isinstance(row, dict) for row in records):
            raise BackendConnectionError("DataWorks returned no valid DataEntityList.", context=source)
        return data, source

    @staticmethod
    def collection(payload, source, request):
        action = source["action"]
        root, field = _COLLECTIONS[action]
        page = payload.get(root)
        if not isinstance(page, dict):
            raise BackendConnectionError(f"DataWorks returned no {root}.", context=source)
        rows = page.get(field)
        # Public dependency results can also use a flat TaskInstances array.
        flat = field in {"UpstreamTaskInstances", "DownstreamTaskInstances"} and field not in page
        if flat:
            rows = page.get("TaskInstances")
        if not isinstance(rows, list) or len(rows) > request["PageSize"]:
            raise BackendConnectionError(f"DataWorks returned an invalid {field} page.", context=source)
        total = _number(page.get("TotalCount"))
        number = "PageNum" if action == "GetMetaColumnLineage" else "PageNumber"
        for name in (number, "PageSize"):
            # Empty quality responses omit page metadata.
            if name not in page and not rows and total == 0 and root == "PageInfo":
                continue
            if _number(page.get(name)) != request[name]:
                raise BackendConnectionError("DataWorks returned a different page or size.", context=source)
        return [_record(row, source, request, flat=flat) for row in rows], total

    @staticmethod
    def detail(payload, source, request):
        root = {"GetProject": "Data", "GetTaskInstance": "TaskInstance",
                "GetDataQualityScanRun": "DataQualityScanRun"}[source["action"]]
        return _record(payload.get(root), source, request)


_COLLECTIONS = {
    "GetMetaColumnLineage": ("Data", "DataEntityList"),
    "ListProjectsOfMember": ("Data", "Projects"),
    "ListProjects": ("PagingInfo", "Projects"),
    "ListTasks": ("PagingInfo", "Tasks"),
    "ListTaskInstances": ("PagingInfo", "TaskInstances"),
    "ListUpstreamTaskInstances": ("PagingInfo", "UpstreamTaskInstances"),
    "ListDownstreamTaskInstances": ("PagingInfo", "DownstreamTaskInstances"),
    "ListDataQualityScans": ("PageInfo", "DataQualityScans"),
    "ListDataQualityScanRuns": ("PageInfo", "DataQualityScanRuns"),
}


def _number(value):
    # Internal workspace totals and page sizes can be decimal strings.
    if type(value) is int and value >= 0:
        return value
    if isinstance(value, str) and re.fullmatch("[0-9]{1,20}", value):
        return int(value)
    return None


def _record(row, source, request, *, flat=False):
    """Project a single record. Never expose app keys, scripts, samples or scan specifications."""
    action = source["action"]

    def check(valid):
        if not valid:
            raise BackendConnectionError("Invalid or out-of-scope DataWorks record.", context=source)

    check(isinstance(row, dict))
    if action == "GetMetaColumnLineage":
        check(isinstance(row.get("ColumnGuid"), str) and row["ColumnGuid"].strip())
        return {"column_guid": row["ColumnGuid"], "column_name": row.get("ColumnName"),
                "table_name": row.get("TableName"), "database_name": row.get("DatabaseName")}
    if action in ("ListProjects", "ListProjectsOfMember", "GetProject"):
        project = _number(row.get("ProjectId", row.get("Id")))
        check(project and ("ProjectId" not in request or project == request["ProjectId"]))
        detail = action == "GetProject"
        return {"workspace_id": project, "identifier": row.get("ProjectIdentifier") if detail else
                row.get("ProjectName", row.get("Name")),
                "display_name": row.get("ProjectName") if detail else row.get("DisplayName"),
                "status": row.get("Status")}
    dependency = action in {"ListUpstreamTaskInstances", "ListDownstreamTaskInstances"}
    if dependency and not flat:
        relation = row.get("DependencyType")
        row = row.get("TaskInstance")
        check(isinstance(row, dict))
    record_id = _number(row.get("Id"))
    check(record_id and (dependency or "Id" not in request or record_id == request["Id"]))
    project = _number(row.get("ProjectId"))
    if "ProjectId" in request and action != "ListDataQualityScanRuns":
        check(project == request["ProjectId"])
    if "Status" in request:
        check(row.get("Status") == request["Status"])
    if action == "ListDataQualityScans":
        return {"scan_id": record_id, "workspace_id": project, "name": row.get("Name"),
                "modified_at_ms": row.get("ModifyTime")}
    if action in ("ListDataQualityScanRuns", "GetDataQualityScanRun"):
        check(isinstance(row.get("Status"), str) and row["Status"])
        result = {"run_id": record_id, "status": row["Status"], "created_at_ms": row.get("CreateTime"),
                  "finished_at_ms": row.get("FinishTime")}
        if action == "GetDataQualityScanRun":
            scan = row.get("Scan")
            check(isinstance(scan, dict) and _number(scan.get("Id")) and _number(scan.get("ProjectId")))
            rules = row.get("Results")
            check(rules is None or (isinstance(rules, list) and all(isinstance(r, dict) for r in rules)))
            result.update(scan_id=_number(scan["Id"]), workspace_id=_number(scan["ProjectId"]),
                          rule_statuses=None if rules is None else [r.get("Status") for r in rules])
        return result
    env = row.get("EnvType", row.get("ProjectEnv"))
    if "EnvType" in request or "ProjectEnv" in request:
        check(env == request.get("EnvType", request.get("ProjectEnv")))
    if action == "ListTasks":
        return {"task_id": record_id, "name": row.get("Name"), "workspace_id": project,
                "env": env, "task_type": row.get("Type")}
    for key in ("Bizdate", "TaskId"):
        if key in request:
            check(_number(row.get(key)) == request[key])
    check(isinstance(row.get("Status"), str) and row["Status"])
    instance = {"instance_id": record_id, "task_id": _number(row.get("TaskId")),
                "workspace_id": project, "env": env, "status": row["Status"],
                "task_name": row.get("TaskName"), "task_type": row.get("TaskType"),
                "biz_date_ms": row.get("Bizdate"), "run_number": row.get("RunNumber"),
                "started_at_ms": row.get("StartedTime"), "finished_at_ms": row.get("FinishedTime")}
    recurrence = row.get("TriggerRecurrence")
    if isinstance(recurrence, str) and recurrence:
        instance["trigger_recurrence"] = recurrence
    if dependency:
        instance["dependency_type"] = None if flat else relation
    return instance
