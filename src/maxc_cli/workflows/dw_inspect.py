"""DataWorks code provenance, version comparisons and scoped metadata reads."""

import difflib
import re
from datetime import datetime, timedelta, timezone

from ..auth.providers import resolve_auth_connection
from ..backends.dw_inspect import InspectionAPI
from ..contracts.dw_authoring import decode, script_digest, single_node
from ..exceptions import BackendConnectionError, FeatureUnavailableError, MaxCError, ValidationError
from ..state.files import publish_script
from .dataworks import _bizdate, _emit, table_guid
from .dw_metadata import inspect_metadata, metadata


def _code(source, script):
    if not isinstance(script, str) or not script.strip():
        raise FeatureUnavailableError("No readable script returned for this object.")
    return {
        "code_source": source,
        "script": script,
        "sha256": script_digest(script),
    }


def _require_production(api, record):
    environments = [record[key] for key in ("EnvType", "ProjectEnv") if key in record]
    if not environments or any(value != "Prod" for value in environments):
        raise BackendConnectionError(
            "Cannot confirm production environment.", context=api.sources[-1]
        )


def _task(api, identifier, workspace=None):
    expected = {"Id": identifier}
    if workspace is not None:
        expected["ProjectId"] = workspace
    task = api.checked(
        api.read("GetTask", Id=identifier, ProjectEnv="Prod").get("Task"), **expected
    )
    _require_production(api, task)
    return {
        "task_id": identifier,
        "workspace_id": task.get("ProjectId"),
        "task_name": task.get("Name"),
        **_code("current_production", api.checked(task.get("Script")).get("Content")),
    }


def _instance(api, identifier):
    return api.checked(
        api.read("GetTaskInstance", Id=identifier).get("TaskInstance"), Id=identifier
    )


def _node(api, workspace, identifier):
    return api.checked(
        api.read("GetNode", ProjectId=workspace, Id=identifier).get("Node"),
        ProjectId=workspace,
        Id=identifier,
    )


def _development(api, spec, identifier):
    node = single_node(decode(spec) if isinstance(spec, str) else api.checked(spec), readback=True)
    if str(node.get("id", identifier)) != str(identifier):
        raise BackendConnectionError("Node script does not belong to the requested node.")
    return api.checked(node.get("script")).get("content")


def _snapshot(api, args, identifier):
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._:-]{0,255}", identifier):
        raise ValidationError("Supply an exact snapshot ID from node versions.")
    snap = api.checked(
        api.read("GetSnapshot", Id=identifier).get("Snapshot"),
        Id=identifier,
        Namespace=args.workspace_id,
        ObjectId=args.node_id,
    )
    if snap.get("ContentUrl"):
        raise FeatureUnavailableError(
            "Snapshot requires a separate authorized download. No signed URL was exposed."
        )
    content = api.checked(snap.get("Content"))
    script = content.get("Content")
    if not script and content.get("Spec"):
        script = _development(api, content["Spec"], args.node_id)
    return {"snapshot": metadata(snap), **_code("snapshot", script)}


def _node_code(api, args, action):
    scope = {"node_id": args.node_id, "workspace_id": args.workspace_id}
    if action == "diff":
        left = _snapshot(api, args, args.older)
        right = _snapshot(api, args, args.newer)
        delta = difflib.unified_diff(
            left["script"].splitlines(True),
            right["script"].splitlines(True),
            fromfile=args.older,
            tofile=args.newer,
        )
        return {
            **scope,
            "from": left["snapshot"],
            "to": right["snapshot"],
            "changed": left["sha256"] != right["sha256"],
            "diff": list(delta),
        }
    if args.snapshot_id:
        return {**scope, **_snapshot(api, args, args.snapshot_id)}
    node = _node(api, args.workspace_id, args.node_id)
    return {
        **scope,
        "task_id": node.get("TaskId"),
        **_code("development", _development(api, node.get("Spec"), args.node_id)),
    }


def execute(app, args):
    _, group, action = args.resolved_command.split(".")
    conn = resolve_auth_connection(app.config, cache=app._lazy_cache, require_project=False)
    api = InspectionAPI(conn, app.config.mode == "internal")
    warnings = []
    if group == "table":
        data = _table(api, app, args, warnings)
    elif action in ("list", "get", "versions", "operations", "dependencies"):
        data = inspect_metadata(api, args, group, action)
        if "pagination" in data and data["pagination"]["has_more"] is not False:
            warnings.append("Partial or unknown coverage. Check the next page with the same scope.")
    elif group == "node":
        data = _node_code(api, args, action)
    elif group == "task":
        data = _task(api, args.task_id)
    elif group == "instance":
        row = _instance(api, args.instance_id)
        data = {
            "instance_id": args.instance_id,
            "task_id": row.get("TaskId"),
            "workspace_id": row.get("ProjectId"),
            **_code("instance_script", api.checked(row.get("Script")).get("Content")),
        }
        warnings.append(
            "Instance-reported script. Final parameter expansion and executed SQL are unverified."
        )
    else:
        raise ValidationError("Unsupported inspection command.")
    if getattr(args, "output_file", None) and "script" in data:
        data["output_file"] = str(publish_script(args.output_file, data.pop("script")))
    return _emit(app, args.resolved_command, data, {"requests": api.sources}, warnings)


def _window(args):
    if bool(args.start_date) != bool(args.end_date):
        raise ValidationError("Supply both --start-date and --end-date.")
    today = datetime.now(timezone(timedelta(hours=8))).date()
    if not args.start_date:
        return (today - timedelta(days=6)).isoformat(), today.isoformat()
    if not all(
        re.fullmatch(r"\d{4}-\d{2}-\d{2}", d) for d in (args.start_date, args.end_date)
    ) or _bizdate(args.start_date) > _bizdate(args.end_date):
        raise ValidationError("Use an ordered pair of YYYY-MM-DD dates.")
    return args.start_date, args.end_date


def _scan(api, name, field, **params):
    """Never auto-select from an incomplete scan or a changing total."""
    records = []
    total = None
    # IDE listings carry full scripts. Smaller pages avoid large internal responses.
    size = 20 if name == "ListNodes" and api.internal else 50
    for page in range(1, (150 // size) + 1):
        rows, coverage = api.page(name, field, page, size, **params)
        if name == "ListNodes":
            # Do not retain unrelated node scripts across a workspace scan.
            records.extend(metadata(row) for row in rows)
        else:
            records.extend(rows)
        if page > 1 and total != coverage["total"]:
            coverage["has_more"] = None
        total = coverage["total"]
        if coverage["has_more"] is not True:
            break
    coverage["partial"] = coverage["has_more"] is not False
    return records, coverage


def _resolve_node(api, data, warnings):
    workspace, task = data["workspace_id"], data["task_id"]
    matches = set()
    try:
        rows, coverage = _scan(api, "ListNodes", "Nodes", ProjectId=workspace)
        for row in rows:
            if str(row.get("TaskId")) == str(task):
                api.checked(row, ProjectId=workspace)
                if not _numeric(row.get("Id")):
                    raise BackendConnectionError("Invalid node identity.")
                matches.add(int(row["Id"]))
        data["node_candidates"] = sorted(matches)
        data["node_pagination"] = coverage
        if len(matches) == 1 and coverage["has_more"] is False:
            identifier = next(iter(matches))
            api.checked(_node(api, workspace, identifier), TaskId=task)
            data["node_id"] = identifier
        else:
            warnings.append(
                "No unique node confirmed. Verify a candidate using --node-id or check node list pages."
            )
    except MaxCError as exc:
        data["node_error"] = {
            "code": exc.error_code,
            "message": exc.message,
            "context": exc.context,
        }
        warnings.append("Production script available. Development node lookup failed.")


def _numeric(identifier):
    return bool(re.fullmatch("[1-9][0-9]{0,18}", str(identifier))) and int(identifier) < 2**63


def _latest_by_producer(rows):
    producers = {}
    for row in rows:
        task, space = row.get("TaskId"), row.get("ProjectId")
        key = (str(space), str(task))
        timestamp = str(row.get("EndTime") or row.get("StartTime") or "")
        if timestamp:
            try:
                timestamp = datetime.strptime(timestamp, "%Y-%m-%d %H:%M:%S").isoformat(sep=" ")
            except ValueError:
                raise BackendConnectionError("Invalid output timestamp.") from None
        if key not in producers or timestamp > producers[key]["time"]:
            producers[key] = dict(
                workspace_id=space,
                task_id=str(task),
                instance_id=row.get("TaskInstanceId"),
                time=timestamp,
            )
    return list(producers.values())


def _table(api, app, args, warnings):
    start, end = _window(args)
    guid = table_guid(
        app,
        args.table_name,
        args.project,
        args.table_guid,
        app.config.default_project or api.connection.project,
        command=args.resolved_command,
    )
    query = dict(TableGuid=guid, StartDate=start, EndDate=end)
    if args.task_id:
        query["TaskId"] = str(args.task_id)
    rows, coverage = _scan(api, "GetMetaTableOutput", "DataEntityList", **query)
    producers = _latest_by_producer(rows)
    data = {
        "table_guid": guid,
        "start_date": start,
        "end_date": end,
        "candidates": producers,
        "pagination": coverage,
    }
    if coverage["has_more"] is not False:
        warnings.append(
            "Incomplete output history. Narrow the dates or specify --task-id before reading code."
        )
        return data
    if not producers:
        if api.internal and not args.task_id:
            records = api.read("GetMetaTableProducingTasks", TableGuid=guid).get("Data")
            if not isinstance(records, list):
                raise BackendConnectionError("Invalid table producer listing.")
            data["associated_tasks"] = [
                {"task_id": api.checked(r).get("taskId"), "name": r.get("taskName")}
                for r in records
            ]
        warnings.append(
            "No output found. Widen the date range or verify an associated task before using task code."
        )
        return data
    if len(producers) != 1:
        warnings.append("Multiple producers. Select an exact --task-id or narrow the date range.")
        return data
    candidate = data["candidates"][0]
    task, workspace, instance = (
        candidate["task_id"],
        candidate["workspace_id"],
        candidate["instance_id"],
    )
    if not all(_numeric(v) for v in (task, workspace, instance)):
        warnings.append("Missing or non-numeric producer identity. No script selected.")
        return data
    record = api.checked(_instance(api, instance), TaskId=task, ProjectId=workspace)
    _require_production(api, record)
    data.update(_task(api, int(task), int(workspace)), instance_id=instance)
    warnings.append(
        "Dates select producer evidence. The script is current production code, not a historical snapshot."
    )
    if args.node_id:
        api.checked(_node(api, workspace, args.node_id), TaskId=task)
        data["node_id"] = args.node_id
    elif args.resolve_node:
        _resolve_node(api, data, warnings)
    return data
