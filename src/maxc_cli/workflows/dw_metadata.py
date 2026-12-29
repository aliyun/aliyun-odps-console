"""Project DataWorks development objects without exposing script or connection bodies."""

import re

from .dataworks import _bizdate

_LIST = {
    "node": ("ListNodes", "Nodes"),
    "workflow": ("ListWorkflowDefinitions", "WorkflowDefinitions"),
    "deployment": ("ListPipelineRuns", "PipelineRuns"),
    "function": ("ListFunctions", "Functions"),
    "resource": ("ListResources", "Resources"),
    "datasource": ("ListDataSources", "DataSources"),
}
_GET = {"function": "Function", "resource": "Resource", "workflow": "WorkflowDefinition"}
# Do not pass through nested Script, Spec, connection Content, URLs or operation payloads.
_FIELDS = set(
    (
        "Id Name ProjectId TaskId TaskInstanceId WorkflowId Type Owner CreateTime ModifyTime "
        "Creator Status Recurrence DependencyType DataSourceType EnvType ConnectStatus "
        "SubType Shared Namespace ObjectId Version OperationSeq User ClassName SourceType TargetType"
    ).split()
)


def metadata(record):
    return {k: v for k, v in record.items() if k in _FIELDS and isinstance(v, (int, str, bool))}


def inspect_metadata(api, args, group, action):
    if action == "get":
        kind = _GET[group]
        params = dict(ProjectId=args.workspace_id, Id=getattr(args, group + "_id"))
        if group == "workflow":
            params["IncludeScriptContent"] = False
        record = api.read("Get" + kind, **params).get(kind)
        return metadata(api.checked(record, ProjectId=args.workspace_id, Id=params["Id"]))

    if action == "versions":
        name, field = "ListSnapshots", "Snapshots"
        params = dict(Namespace=str(args.workspace_id), ObjectId=str(args.node_id), Type=args.type)
    elif action == "operations":
        name = "ListTaskOperationLogs" if group == "task" else "ListTaskInstanceOperationLogs"
        field = "OperationLogs"
        params = {"Id": getattr(args, group + "_id")}
        if args.date:
            params["Date"] = _bizdate(args.date)
        if group == "task":
            params["ProjectEnv"] = "Prod"
    elif action == "dependencies" and group == "task":
        field = "UpstreamTasks" if args.direction == "up" else "DownstreamTasks"
        name, params = "List" + field, dict(Id=args.task_id, ProjectEnv="Prod")
    elif action == "dependencies":
        name, field, params = (
            "ListNodeDependencies",
            "Nodes",
            dict(ProjectId=args.workspace_id, Id=args.node_id),
        )
    else:
        name, field = _LIST[group]
        params = {"ProjectId": args.workspace_id}
    rows, page = api.page(name, field, args.page, args.limit, **params)
    if action == "dependencies":
        # DataWorks distinguishes IDE input dependencies from scheduled tasks.
        params["direction"] = args.direction if group == "task" else "up"
        params["depth"] = 1
    items = []
    for row in rows:
        item = metadata(row)
        if action == "operations":
            # Keep short human-readable event labels, omit free-form request bodies.
            content = row.get("OperationContent")
            if (
                isinstance(content, str)
                and re.fullmatch(r"[\w ()-]{1,80}", content)
                and not re.search(
                    r"(?i)token|secret|password|credential|access.?key|bearer|authorization",
                    content,
                )
            ):
                item["OperationContent"] = content
        if "Task" in row:
            item["Task"] = metadata(api.checked(row["Task"]))
        items.append(item)
    return {"scope": params, "items": items, "pagination": page}
