"""Synthetic SQL inspection cases, separate from the DI publication cycle."""

import json


def routes(internal):
    env = "EnvType" if internal else "ProjectEnv"
    snap = "GET" if internal else "POST"
    page = dict(PageSize=10, PageNumber=1)
    project = dict(ProjectId=17)
    node = dict(**project, Id=92, TaskId=43, Name="sql_node")
    script = {"runtime": {"command": "ODPS_SQL"}, "content": "select 2"}
    spec = {"kind": "Node", "spec": {"nodes": [{"id": "92", "script": script}]}}
    snapshot = dict(Namespace="17", ObjectId="92", Type="Deployed")
    task = {"Id": 43, env: "Prod"}
    row = dict(node, Content="must-not-be-projected", Script={"Content": "must-not-be-projected"})

    def listing(field, record):
        return {"PagingInfo": {**page, "TotalCount": 1, field: [record]}}

    result = {
        "GetTask": (
            "GET",
            task,
            {"Task": dict(task, ProjectId=17, Script={"Content": "select 1"})},
        ),
        "GetTaskInstance": (
            "GET",
            {"Id": 1002},
            {
                "TaskInstance": {
                    **task,
                    "Id": 1002,
                    "TaskId": 43,
                    "ProjectId": 17,
                    "Script": {"Content": "select 0"},
                }
            },
        ),
        "GetIdeNode" if internal else "GetNode": (
            "GET",
            dict(project, Id=92),
            {"Node": dict(node, Spec=json.dumps(spec))},
        ),
        "ListSnapshots": (
            snap,
            dict(page, **snapshot),
            listing("Snapshots", dict(snapshot, Id="s1")),
        ),
        "ListNodeDependencies": ("GET", dict(page, **project, Id=92), listing("Nodes", row)),
        "ListUpstreamTasks": ("GET", dict(page, **task), listing("UpstreamTasks", {"Task": row})),
        "ListTaskOperationLogs": (
            "GET",
            dict(page, **task),
            listing("OperationLogs", {"TaskId": 43}),
        ),
        "ListTaskInstanceOperationLogs": (
            "GET",
            dict(page, Id=1002),
            listing("OperationLogs", {"TaskInstanceId": 1002}),
        ),
    }
    for field in (
        "Resources",
        "Functions",
        "WorkflowDefinitions",
        "Nodes",
        "PipelineRuns",
        "DataSources",
    ):
        action = (
            {"Nodes": "ListIdeNodes", "PipelineRuns": "ListDeploymentPipelines"}.get(
                field, "List" + field
            )
            if internal
            else "List" + field
        )
        payload = listing("Deployments" if internal and field == "PipelineRuns" else field, row)
        if internal and field == "DataSources":
            payload = {"Data": payload["PagingInfo"]}
        result[action] = ("GET", dict(page, **project), payload)
    for kind in ("Resource", "Function", "WorkflowDefinition"):
        params = dict(project, Id=92)
        if kind == "WorkflowDefinition":
            params["IncludeScriptContent"] = "false"
        result["Get" + kind] = ("GET", params, {kind: row})
    return result


def response(action, method, query, internal):
    if (
        action == "GetSnapshot"
        and query.get("Id") in (["s1"], ["s2"])
        and method == ("GET" if internal else "POST")
    ):
        sid = query["Id"][0]
        return {
            "Snapshot": {
                "Id": sid,
                "Namespace": "17",
                "ObjectId": "92",
                "Content": {"Content": "select " + sid[-1]},
            }
        }
    route = routes(internal).get(action)
    if route and method == route[0] and query == {k: [str(v)] for k, v in route[1].items()}:
        return route[2]
    return None


def exercise(cli, traffic, check, internal):
    def run(cmd, args, events, key, value):
        data = check(cli, "dataworks." + cmd, args.split(), [e + " /" for e in events], traffic)
        cli.expect(
            "dataworks." + cmd,
            data.get(key) == value and "must-not-be-projected" not in json.dumps(data),
            "Unexpected inspection result",
        )

    ws = "--workspace-id 17"
    node = ws + " --node-id 92"
    snap = "GET " if internal else "POST "
    run(
        "table.code",
        "--table-guid odps.test_project.events --start-date 2026-12-14 --end-date 2026-12-15",
        ["POST GetMetaTableOutput", "GET GetTaskInstance", "GET GetTask"],
        "script",
        "select 1",
    )
    run("task.code", "--task-id 43", ["GET GetTask"], "script", "select 1")
    run("instance.code", "--instance-id 1002", ["GET GetTaskInstance"], "script", "select 0")
    run("node.code", node, ["GET GetIdeNode" if internal else "GET GetNode"], "script", "select 2")
    run("node.diff", node + " --from s1 --to s2", [snap + "GetSnapshot"] * 2, "changed", True)
    run(
        "node.versions",
        node,
        [snap + "ListSnapshots"],
        "items",
        [{"Id": "s1", "Type": "Deployed", "Namespace": "17", "ObjectId": "92"}],
    )
    run(
        "node.dependencies",
        node,
        ["GET ListNodeDependencies"],
        "scope",
        {"ProjectId": 17, "Id": 92, "direction": "up", "depth": 1},
    )
    run(
        "task.dependencies",
        "--task-id 43 --direction up",
        ["GET ListUpstreamTasks"],
        "scope",
        {"Id": 43, "ProjectEnv": "Prod", "direction": "up", "depth": 1},
    )
    run("task.operations", "--task-id 43", ["GET ListTaskOperationLogs"], "items", [{"TaskId": 43}])
    run(
        "instance.operations",
        "--instance-id 1002",
        ["GET ListTaskInstanceOperationLogs"],
        "items",
        [{"TaskInstanceId": 1002}],
    )
    for group, action in (
        ("function", "Functions"),
        ("resource", "Resources"),
        ("workflow", "WorkflowDefinitions"),
        ("deployment", "DeploymentPipelines" if internal else "PipelineRuns"),
        ("node", "IdeNodes" if internal else "Nodes"),
        ("datasource", "DataSources"),
    ):
        run(group + ".list", ws, ["GET List" + action], "scope", {"ProjectId": 17})
    for group, kind in (
        ("function", "Function"),
        ("resource", "Resource"),
        ("workflow", "WorkflowDefinition"),
    ):
        run(group + ".get", ws + " --" + group + "-id 92", ["GET Get" + kind], "Id", 92)
