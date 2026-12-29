"""One explicit, scope-bound DataWorks read per invocation."""

import re
from datetime import date, datetime, timedelta, timezone

from ..auth.providers import resolve_auth_connection
from ..backends.dataworks import DataWorksOpenAPI, check_output
from ..contracts.dataworks import DataWorksQuery
from ..contracts.pagination import source_cursor, source_token
from ..exceptions import BackendConnectionError, ValidationError
from ..models import AgentHints, Envelope

_IDENTIFIER = r"[A-Za-z_][A-Za-z0-9_-]{0,254}"


def table_guid(app, table, project, guid, default_project, *, command):
    if guid is not None:
        if table is not None or project is not None:
            raise ValidationError("Use --table-guid alone or a table name with its project.")
        if not re.fullmatch(rf"odps\.{_IDENTIFIER}\.(?:{_IDENTIFIER}\.)?{_IDENTIFIER}", guid):
            raise ValidationError("Use an exact ODPS table GUID from DataWorks.")
        return guid
    if not table:
        raise ValidationError("Supply a table name or --table-guid.")
    parts = table.split(".")
    if project is None:
        # DataWorks accepts project.table. Preserve the catalog alias's default-project guard.
        qualified = len(parts) == 2 and command.startswith("dataworks.table.")
        project = parts[0] if qualified else default_project
    if (not re.fullmatch(_IDENTIFIER, project or "") or not re.fullmatch(_IDENTIFIER, parts[-1])
            or len(parts) > 2 or (len(parts) == 2 and parts[0] != project)
            or app.config.default_schema not in (None, "", "default")):
        raise ValidationError(
            "Cannot unambiguously map this table to a DataWorks GUID.",
            suggestion="For a two-tier table use <table> --project <project>. For schemas use --table-guid.",
        )
    return f"odps.{project}.{parts[-1]}"


def _page(app, command, action, params, *, table, project, guid, limit, cursor):
    if not 1 <= limit <= 100:
        raise ValidationError("Use --limit between 1 and 100.")
    connection = resolve_auth_connection(app.config, cache=app._lazy_cache, require_project=False)
    guid = table_guid(
        app, table, project, guid, app.config.default_project or connection.project, command=command
    )
    api = DataWorksOpenAPI(connection, internal=app.config.mode == "internal")
    query = {"TableGuid": guid, "PageSize": limit, **params}
    scope = {"action": action, "version": api.version, "host": api.endpoint, "region": api.region, **query}
    token = source_token(cursor, scope)
    if action == "GetMetaTableLineage":
        if token is not None:
            query["NextPrimaryKey"] = token
    else:
        if token is not None and not re.fullmatch(r"[2-9]|[12][0-9]|30", token):
            raise ValidationError("Use the next_cursor returned by the previous output page.")
        query["PageNumber"] = int(token or 1)
    data, source = api.read_page(action, query)
    if len(data["DataEntityList"]) > limit:
        raise BackendConnectionError("DataWorks exceeded the requested page size.", context=source)
    return query, scope, data, source


def _result(app, command, query, source, content, pagination, warnings):
    data = {"table_guid": query["TableGuid"], **content, "source": source, "pagination": pagination}
    return _emit(app, command, data, source, warnings)


def _emit(app, command, data, source, warnings):
    envelope = Envelope(command=command, status="success", data=data,
                        metadata={"source": source}, agent_hints=AgentHints(warnings=warnings))
    app.log(command, envelope.status, envelope.metadata)
    return envelope


def table_lineage(self, *, direction, command="meta.lineage", **options):
    query, scope, data, source = _page(self, command, "GetMetaTableLineage", {"Direction": direction}, **options)
    tables = []
    for row in data["DataEntityList"]:
        if not isinstance(row.get("TableGuid"), str) or not row["TableGuid"].strip():
            raise BackendConnectionError("DataWorks returned a relationship without a table GUID.", context=source)
        tables.append({"table_guid": row["TableGuid"], "table_name": row.get("TableName")})
    more = data.get("HasNext")
    token = data.get("NextPrimaryKey")
    warnings = []
    cursor = None
    if type(more) is not bool:
        more = None
        warnings.append("DataWorks did not report HasNext. Coverage is unknown.")
    elif more:
        if (isinstance(token, str) and token.strip() and len(token) <= 4096
                and token != query.get("NextPrimaryKey")):
            cursor = source_cursor(token, scope)
        if not cursor or len(cursor) > 8192:
            cursor = None
            warnings.append("DataWorks reports more relationships without a usable continuation. Results are partial.")
    page = {"limit": query["PageSize"], "has_more": more, "next_cursor": cursor}
    return _result(self, command, query, source, {"direction": direction, "tables": tables}, page, warnings)


def table_outputs(self, *, start, end, task_id, command="meta.outputs", **options):
    try:
        if not all(date.fromisoformat(value).isoformat() == value for value in (start, end)) or start > end:
            raise ValueError
    except ValueError:
        raise ValidationError("Use YYYY-MM-DD dates with --start-date on or before --end-date.") from None
    params = {"StartDate": start, "EndDate": end}
    if task_id is not None:
        if not task_id.strip() or task_id.strip() != task_id:
            raise ValidationError("Use an exact DataWorks --task-id.")
        params["TaskId"] = task_id
    query, scope, data, source = _page(self, command, "GetMetaTableOutput", params, **options)
    page, limit = query["PageNumber"], query["PageSize"]
    if (type(data.get("PageNumber")) is not int or type(data.get("PageSize")) is not int
            or data["PageNumber"] != page or data["PageSize"] != limit):
        raise BackendConnectionError("DataWorks returned a different output page or size.", context=source)
    outputs = []
    for row in data["DataEntityList"]:
        check_output(row, query, source, internal=self.config.mode == "internal")
        outputs.append({"dw_project_id": row.get("ProjectId"), "dw_task_id": str(row["TaskId"]),
                        "dw_task_instance_id": row.get("TaskInstanceId"), "start_time": row.get("StartTime"),
                        "end_time": row.get("EndTime"), "wait_time": row.get("WaitTime")})
    total = data.get("TotalCount")
    seen = (page - 1) * limit + len(outputs)
    cursor = None
    warnings = []
    if type(total) is not int or total < seen:
        more = None
        warnings.append("DataWorks returned a missing or inconsistent total. Coverage is unknown.")
    else:
        more = seen < total
        if more and (len(outputs) < limit or page >= 30):
            warnings.append("More outputs exist but the page ended early or reached the page limit. Results are partial.")
        elif more:
            cursor = source_cursor(str(page + 1), scope)
    pagination = {"page": page, "limit": limit, "total": total, "has_more": more, "next_cursor": cursor}
    content = {"start_date": start, "end_date": end, "outputs": outputs}
    return _result(self, command, query, source, content, pagination, warnings)


def _bizdate(value):
    if re.fullmatch(r"[1-9][0-9]{12}", value):
        return int(value)
    try:
        day = date.fromisoformat(value)
        if day.isoformat() != value:
            raise ValueError
    except ValueError:
        raise ValidationError("Use YYYY-MM-DD (UTC+08:00) or a 13-digit Unix timestamp for --biz-date.") from None
    return int(datetime.combine(day, datetime.min.time(), timezone(timedelta(hours=8))).timestamp()) * 1000


def _operation(command, opts, internal):
    """Return the fixed read action, parameters and the public output key."""
    if command == "dataworks.workspace.list":
        if internal:
            if opts.tenant or not re.fullmatch(r"(?:WB)?[0-9]{1,32}", opts.member_id or ""):
                raise ValidationError("Internal workspaces require --member-id with the exact member base ID.")
            return "ListProjectsOfMember", {"MemberBaseId": opts.member_id}, "workspaces"
        if not opts.tenant or opts.member_id is not None:
            raise ValidationError("Public workspace listing requires explicit --tenant scope. Member filtering is unavailable.")
        return "ListProjects", {}, "workspaces"
    if command == "dataworks.workspace.get":
        return "GetProject", {"ProjectId": opts.workspace_id}, "workspace"
    if command in ("dataworks.column-lineage", "dataworks.column.lineage"):
        if not re.fullmatch(r"odps(?:\.[^\s./?#]{1,255}){3,4}", opts.column_guid or ""):
            raise ValidationError("Supply the exact ODPS --column-guid from DataWorks.")
        return "GetMetaColumnLineage", {"ColumnGuid": opts.column_guid, "Direction": opts.direction}, "columns"
    if command in ("dataworks.task.list", "dataworks.instance.list"):
        args = {"ProjectId": opts.workspace_id, "EnvType" if internal else "ProjectEnv": opts.env}
        if command == "dataworks.task.list":
            return "ListTasks", dict(args, Name=opts.name), "tasks"
        return "ListTaskInstances", dict(args, Bizdate=_bizdate(opts.biz_date), TaskId=opts.task_id,
                                         Status=opts.status), "instances"
    if command == "dataworks.instance.get":
        return "GetTaskInstance", {"Id": opts.instance_id}, "instance"
    if command == "dataworks.instance.dependencies":
        action = "ListUpstreamTaskInstances" if opts.direction == "up" else "ListDownstreamTaskInstances"
        return action, {"Id": opts.instance_id}, "dependencies"
    if command == "dataworks.quality.scans":
        return "ListDataQualityScans", {"ProjectId": opts.workspace_id, "Table": opts.table}, "scans"
    if command == "dataworks.quality.runs":
        return "ListDataQualityScanRuns", {"ProjectId": opts.workspace_id,
                                           "DataQualityScanId": opts.scan_id, "Status": opts.status}, "runs"
    if command == "dataworks.quality.get":
        return "GetDataQualityScanRun", {"Id": opts.run_id}, "run"
    raise ValidationError("Unknown DataWorks operation.")


def dataworks_read(self, command, opts: DataWorksQuery):
    internal = self.config.mode == "internal"
    action, params, key = _operation(command, opts, internal)
    params = {k: v for k, v in params.items() if v is not None}
    for value in params.values():
        if isinstance(value, str) and (not value.strip() or value.strip() != value):
            raise ValidationError("DataWorks filters cannot be blank or padded with whitespace.")
    if not 1 <= opts.limit <= 100:
        raise ValidationError("Use --limit between 1 and 100.")
    connection = resolve_auth_connection(self.config, cache=self._lazy_cache, require_project=False)
    api = DataWorksOpenAPI(connection, internal=internal, action=action)
    paged = key not in {"workspace", "instance", "run"}
    scope = {"action": action, "version": api.version, "host": api.endpoint, "region": api.region,
             "limit": opts.limit, **params}
    request = dict(params)
    if paged:
        token = source_token(opts.cursor, scope)
        if token is not None and (not re.fullmatch("[1-9][0-9]{0,8}", token) or int(token) < 2):
            raise ValidationError("Use the next_cursor from the previous DataWorks page.")
        page = int(token or 1)
        request["PageSize"] = opts.limit
        request["PageNum" if key == "columns" else "PageNumber"] = page
    payload, source = api.read(action, request)
    data = {"source": source}
    warnings = []
    if key == "workspaces":
        data["scope"] = "member" if internal else "tenant"
    for field in ("workspace_id", "direction", "column_guid", "biz_date", "env", "scan_id", "task_id"):
        value = getattr(opts, field)
        if value is not None:
            data[field] = value
    if key == "dependencies":
        data["instance_id"] = opts.instance_id
    if paged:
        records, total = api.collection(payload, source, request)
        seen = (page - 1) * opts.limit + len(records)
        cursor = None
        if total is None or total < seen:
            more = None
            warnings.append("DataWorks returned a missing or inconsistent total. Coverage is unknown.")
        else:
            more = seen < total
            if more and (len(records) < opts.limit or page >= 999999999):
                warnings.append("DataWorks reports more records but the page ended early. Results are partial.")
            elif more:
                cursor = source_cursor(str(page + 1), scope)
        data["pagination"] = {"page": page, "limit": opts.limit, "total": total, "has_more": more,
                              "next_cursor": cursor}
        data[key] = records
    else:
        data[key] = api.detail(payload, source, request)
    if key in ("instance", "instances"):
        rows = [data[key]] if key == "instance" else data[key]
        expired = [str(r["instance_id"]) for r in rows if r.get("trigger_recurrence") == "RealtimeDeprecated"]
        if expired:
            warnings.append(
                "RealtimeDeprecated: expired instances skip execution even with Success status "
                f"({', '.join(expired)}). For same-day execution schedule more than 10 minutes "
                "after production publication. Check logs before considering a backfill."
            )
    return _emit(self, command, data, source, warnings)
