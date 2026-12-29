"""Isolated single-node publication cycle for release CLI checks."""

import json
from urllib.parse import parse_qs


def spec(node_id=None):
    script = {
        "steps": [
            {"category": role, "stepType": "stream", "parameter": {}}
            for role in ("reader", "writer")
        ]
    }
    node = {
        "name": "fixture_daily",
        "owner": "123",
        "recurrence": "Normal",
        "instanceMode": "Immediately",
        "trigger": {
            "type": "Scheduler",
            "timezone": "Asia/Shanghai",
            "cron": "00 15 13 * * ?" if node_id else "00 00 13 * * ?",
        },
        "script": {"runtime": {"command": "DI"}, "content": json.dumps(script)},
    }
    if node_id:
        node["id"] = node_id
    return {"kind": "Node", "version": "1.1.0", "spec": {"nodes": [node]}}


def response(state, action, method, query, body, internal):
    form = parse_qs(body.decode())
    node_read, submit, pipeline, advance = (
        ("GetIdeNode", "CreateDeployment", "GetDeploymentPipeline", "ExecDeploymentStage")
        if internal
        else ("GetNode", "CreatePipelineRun", "GetPipelineRun", "ExecPipelineRunStage")
    )
    scope = {"ProjectId": ["17"]}
    if action in ("CreateNode", "UpdateNode") and method == "POST" and not query:
        create = action == "CreateNode"
        payload = form.pop("Spec", [""])[0]
        fields = {"Scene": ["DATAWORKS_PROJECT"]} if create else {"Id": ["91"]}
        if form != {**scope, **fields} or json.loads(payload) != spec(None if create else 91):
            return None
        state["spec"] = payload
        return {"Id": 91} if create else {"Success": True}
    if action == node_read and method == "GET" and query == {**scope, "Id": ["91"]} and not body:
        return {"Node": {"Id": 91, "ProjectId": 17, "TaskId": 42, "Spec": state.get("spec")}}
    if action == submit and method == "POST" and not query:
        expected = {**scope, "Type": ["Online"], "ObjectIds": ['["91"]']}
        if not internal:
            expected["RunMode"] = ["Normal"]
        if form == expected:
            state["status"] = "Init"
            return {"Id": "fixture-pub"}
    if (
        action == pipeline
        and method == "GET"
        and query == {**scope, "Id": ["fixture-pub"]}
        and not body
    ):
        status = state.get("status")
        return {
            "Pipeline": {
                "Id": "fixture-pub",
                "ProjectId": 17,
                "Status": status,
                "Stages": [{"Code": "PROD", "Status": status}],
            }
        }
    if action == advance and method == "POST" and query == scope:
        if form == {"Id": ["fixture-pub"], "Code": ["PROD"]} and state.get("status") == "Init":
            state["status"] = "Success"
            return {"Success": True}
    env = "EnvType" if internal else "ProjectEnv"
    if (
        action == "GetTask"
        and method == "GET"
        and query == {"Id": ["42"], env: ["Prod"]}
        and not body
    ):
        node = spec(91)["spec"]["nodes"][0]
        return {
            "Task": {
                "Id": 42,
                "ProjectId": 17,
                env: "Prod",
                "Name": node["name"],
                "Owner": "123",
                "Type": "DI",
                "InstanceMode": "Immediately",
                "Trigger": {"Cron": node["trigger"]["cron"], "Recurrence": "Normal"},
                "Script": {"Content": node["script"]["content"]},
            }
        }
    return None


def exercise(cli, traffic, check, internal):
    read, submit, pipeline, advance = (
        (
            "GET GetIdeNode /",
            "POST CreateDeployment /",
            "GET GetDeploymentPipeline /",
            "POST ExecDeploymentStage /",
        )
        if internal
        else (
            "GET GetNode /",
            "POST CreatePipelineRun /",
            "GET GetPipelineRun /",
            "POST ExecPipelineRunStage /",
        )
    )

    def call(command, args, wire, *, write=False):
        name = "dataworks." + command
        argv = ["--workspace-id", "17", *args]
        if write:
            before = len(traffic)
            rejected = cli.process(name, [*name.split("."), *argv, "--json"])
            cli.expect(
                name,
                rejected.returncode != 0
                and "WRITE_OPT_IN_REQUIRED" in rejected.stdout
                and len(traffic) == before,
                "Write must require explicit opt-in before any request",
            )
            argv.append("--allow-write")
        return check(cli, name, argv, wire, traffic)

    node = ["--node-id", "91"]
    for create in (True, False):
        path = cli.home / "flow.json"
        path.write_text(json.dumps(spec(None if create else 91)), encoding="utf-8")
        args = ["--spec-file", str(path)] + ([] if create else node)
        plan = call("sync.plan" if create else "node.plan", args, [] if create else [read])
        command = "sync.create" if create else "node.save"
        saved = call(
            command,
            [*args, "--force", "--plan-id", plan.get("plan_id", "missing")],
            ["POST CreateNode /", read] if create else [read, "POST UpdateNode /", read],
            write=True,
        )
        cli.expect(
            "dataworks." + command,
            saved.get("verified") and saved.get("node_id") == 91,
            "Development node readback failed",
        )
    current = call("node.get", node, [read])
    cli.expect(
        "dataworks.node.get", current.get("cron") == "00 15 13 * * ?", "Cron was not updated"
    )
    receipt = call(
        "deployment.submit",
        [*node, "--revision", current.get("revision", "missing"), "--ack-production"],
        [read, submit],
        write=True,
    )
    pub = ["--deployment-id", receipt.get("deployment_id", "missing")]
    status = call("deployment.status", pub, [pipeline])
    cli.expect(
        "dataworks.deployment.status",
        status.get("pipeline_status") == "Init",
        "Expected pending stage",
    )
    call(
        "deployment.resume",
        [*pub, "--stage-code", "PROD", "--ack-production"],
        [pipeline, read, advance],
        write=True,
    )
    result = call("deployment.verify", pub, [pipeline, read, "GET GetTask /"])
    cli.expect(
        "dataworks.deployment.verify",
        result.get("verified") and result.get("deployed") and result.get("task_id") == 42,
        "Production snapshot did not match",
    )
