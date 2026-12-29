"""Exercise both native DataWorks routes with synthetic responses."""

import json
import os
import subprocess
import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from maxc_cli import cli
from maxc_cli.exceptions import BackendConnectionError, ValidationError
from maxc_cli.workflows import dw_authoring as dw

pytestmark = pytest.mark.unit


def test_gate():
    p = subprocess.run(
        [
            sys.executable,
            "-m",
            "maxc_cli",
            "dataworks",
            "sync",
            "create",
            "--workspace-id",
            "17",
            "--spec-file",
            "absent",
            "--plan-id",
            "x",
            "--force",
            "--json",
        ],
        capture_output=True,
        text=True,
        env={**os.environ, "PYTHONPATH": "src"},
    )
    assert p.returncode == 2
    assert json.loads(p.stdout)["error"]["code"] == "WRITE_OPT_IN_REQUIRED"


@pytest.fixture(params=["internal", "public"])
def setup(request, monkeypatch, tmp_path):
    from alibabacloud_tea_openapi.client import Client

    mode = request.param
    from maxc_cli.backends import dw_authoring as backend

    monkeypatch.setattr(backend, "time", SimpleNamespace(monotonic=lambda: 1.0, sleep=Mock()))
    monkeypatch.delenv("MAXCOMPUTE_DATAWORKS_ENDPOINT", raising=False)
    if mode == "internal":
        monkeypatch.setenv("MAXCOMPUTE_DATAWORKS_ENDPOINT", "dw.internal.invalid")
    account = SimpleNamespace(access_id="test-only", secret_access_key="test-only")
    connection = SimpleNamespace(region_name="cn-shanghai", openapi_account=lambda: account)
    monkeypatch.setattr(dw, "resolve_auth_connection", lambda *a, **kw: connection)
    app = SimpleNamespace(
        config=SimpleNamespace(mode=mode, state_dir=tmp_path / "state"),
        _lazy_cache=None,
        log=Mock(),
    )
    script = {
        "steps": [
            {
                "category": kind,
                "stepType": plugin,
                "parameter": {"datasource": plugin, "table": "demo"},
            }
            for kind, plugin in [("reader", "odps"), ("writer", "mysql")]
        ]
    }
    node = {
        "name": "daily",
        "owner": "123",
        "recurrence": "Pause",
        "trigger": {"type": "Scheduler", "cron": "00 03 00 * * ?", "timezone": "Asia/Shanghai"},
        "script": {
            "runtime": {"command": "DI"},
            "path": "demo/daily",
            "content": json.dumps(script),
        },
    }
    spec = {"kind": "Node", "version": "1.1.0", "spec": {"nodes": [node]}}
    path = tmp_path / "spec.json"
    path.write_text(json.dumps(spec))
    versions = (
        (
            "2020-09-18",
            "GetIdeNode",
            "CreateDeployment",
            "GetDeploymentPipeline",
            "ExecDeploymentStage",
            "EnvType",
        )
        if mode == "internal"
        else (
            "2024-05-18",
            "GetNode",
            "CreatePipelineRun",
            "GetPipelineRun",
            "ExecPipelineRunStage",
            "ProjectEnv",
        )
    )
    version, get, submit, status, advance, env = versions
    pipeline = {
        "Id": "pub-1",
        "ProjectId": 17,
        "Status": "Init",
        "Stages": [{"Status": "Init", "Code": "DEV"}],
    }
    task = {
        "Type": "DI",
        "Id": 101,
        "ProjectId": 17,
        env: "Prod",
        "Owner": "123",
        "Name": "daily",
        "Trigger": {"Cron": node["trigger"]["cron"], "Recurrence": "Pause"},
        "Script": {"Content": node["script"]["content"]},
    }
    row = {
        "Id": 91,
        "ProjectId": 17,
        "TaskId": 101,
        "Owner": "123",
        "Name": "daily",
        "Spec": path.read_text(),
    }
    responses = {
        get: {"Node": row},
        "CreateNode": {"Id": "91"},
        "UpdateNode": {"Success": True},
        submit: {"Id": "pub-1"},
        status: {"Pipeline": pipeline},
        advance: {"Success": True},
        "GetTask": {"Task": task},
    }
    calls = []

    def intercepted(self, options, req, runtime):
        calls.append(
            (
                options.action,
                options.version,
                req.query,
                req.body,
                runtime.autoretry,
                runtime.max_attempts,
            )
        )
        return {"body": dict(responses[options.action], RequestId="req-1")}

    monkeypatch.setattr(Client, "call_api", intercepted)
    parser = cli.build_parser()

    def invoke(cmd, *flags):
        args = parser.parse_args(
            ["dataworks", *cmd.split(), "--workspace-id", "17", *flags, "--json"]
        )
        return dw.execute(app, args).data

    return SimpleNamespace(**locals())


def test_publication(setup):
    t = setup
    flags = ["--spec-file", str(t.path)]
    plan = t.invoke("sync plan", *flags)
    assert not t.calls and plan["proposed"]["writer"]["source"] == "mysql"
    saved = t.invoke(
        "sync create", *flags, "--force", "--allow-write", "--plan-id", plan["plan_id"]
    )
    assert saved["verified"] and saved["node_id"] == 91
    assert t.calls[0][3]["Scene"] == "DATAWORKS_PROJECT"
    assert json.loads(t.calls[0][3]["Spec"]) == t.spec
    assert t.calls[1][0] == t.get
    assert "stepType" not in json.dumps(saved)
    production = ["--ack-production", "--allow-write"]
    submit = t.invoke(
        "deployment submit", "--node-id", "91", "--revision", saved["revision"], *production
    )
    assert t.calls[-1][0] == t.submit and json.loads(t.calls[-1][3]["ObjectIds"]) == ["91"]
    receipt = ["--deployment-id", submit["deployment_id"]]
    assert not t.invoke("deployment status", *receipt)["deployed"]
    with pytest.raises(ValidationError):
        t.invoke("deployment resume", *receipt, "--stage-code", "PROD", *production)
    t.invoke("deployment resume", *receipt, "--stage-code", "DEV", *production)
    assert t.calls[-1][:4] == (
        t.advance,
        t.version,
        {"ProjectId": "17"},
        {"Id": "pub-1", "Code": "DEV"},
    )
    assert not t.invoke("deployment verify", *receipt)["verified"]
    t.pipeline["Status"] = "Success"
    result = t.invoke("deployment verify", *receipt)
    assert result["verified"] and not result["all_attributes_verified"]
    assert t.calls[-1][2] == {"Id": "101", t.env: "Prod"}
    t.task["Script"]["Content"] = "changed"
    assert not t.invoke("deployment verify", *receipt)["verified"]
    assert all(c[1] == t.version and c[4:] == (False, 1) for c in t.calls)
    assert sum(c[0] == t.advance for c in t.calls) == 1


def test_plan_binds_revision_and_target(setup):
    t = setup
    t.node["id"] = "91"
    t.path.write_text(json.dumps(t.spec))
    flags = ["--spec-file", str(t.path), "--node-id", "91"]
    plan = t.invoke("node plan", *flags)
    save = [*flags, "--force", "--allow-write", "--plan-id", plan["plan_id"]]
    t.row["ModifyTime"] = 11
    with pytest.raises(ValidationError):
        t.invoke("node save", *save)
    del t.row["ModifyTime"]
    t.account.access_id = "other"
    with pytest.raises(ValidationError):
        t.invoke("node save", *save)
    t.account.access_id = "test-only"
    assert t.invoke("node save", *save)["verified"]
    assert sum(c[0] == "UpdateNode" for c in t.calls) == 1


def test_scope_and_redaction(setup):
    t = setup
    t.row["ProjectId"] = 999
    with pytest.raises(BackendConnectionError):
        t.invoke("node get", "--node-id", "91")
    t.responses[t.get] = {
        "Success": False,
        "ErrorCode": "BadRequest",
        "ErrorMessage": "password=hidden",
    }
    with pytest.raises(BackendConnectionError) as failure:
        t.invoke("node get", "--node-id", "91")
    assert failure.value.context["sourceCode"] == "BadRequest"
    assert "hidden" not in str(failure.value.context)


def test_sync_rejects_inline_secrets_and_replay(setup):
    t = setup
    flags = ["--spec-file", str(t.path)]
    plan = t.invoke("sync plan", *flags)
    t.script["steps"][0]["parameter"]["password"] = "hidden"
    t.node["script"]["content"] = json.dumps(t.script)
    t.path.write_text(json.dumps(t.spec))
    with pytest.raises(ValidationError, match="without inline"):
        t.invoke("sync plan", *flags)
    t.path.write_text(t.row["Spec"].replace("daily", "changed"))
    with pytest.raises(ValidationError):
        t.invoke("sync create", *flags, "--plan-id", plan["plan_id"], "--force", "--allow-write")
    assert not t.calls


def test_readback_failure_preserves_node_id(setup):
    t = setup
    flags = ["--spec-file", str(t.path)]
    plan = t.invoke("sync plan", *flags)
    t.row["ProjectId"] = 18
    with pytest.raises(BackendConnectionError) as failure:
        t.invoke("sync create", *flags, "--force", "--allow-write", "--plan-id", plan["plan_id"])
    assert failure.value.context["node_id"] == 91
    assert failure.value.context["write_acknowledged"]
    assert [c[0] for c in t.calls] == ["CreateNode", t.get]


def test_missing_receipt_and_uncertain_write(setup):
    t = setup
    production = ["--ack-production", "--allow-write"]
    receipt = ["--deployment-id", "pub-1"]
    with pytest.raises(ValidationError, match="receipt"):
        t.invoke("deployment resume", *receipt, "--stage-code", "DEV", *production)
    assert t.invoke("deployment status", *receipt)["pipeline_status"] == "Init"
    rev = t.invoke("node get", "--node-id", "91")["revision"]
    t.invoke("deployment submit", "--node-id", "91", "--revision", rev, *production)
    t.responses[t.advance] = {}
    with pytest.raises(BackendConnectionError) as failure:
        t.invoke("deployment resume", *receipt, "--stage-code", "DEV", *production)
    assert failure.value.context["deployment_id"] == "pub-1"
    assert sum(c[0] == t.advance for c in t.calls) == 1


def test_stale_submit_and_sync_guard(setup):
    t = setup
    with pytest.raises(ValidationError, match="revision"):
        t.invoke(
            "deployment submit",
            "--node-id",
            "91",
            "--revision",
            "stale",
            "--ack-production",
            "--allow-write",
        )
    assert not any(c[0] == t.submit for c in t.calls)
    t.script["steps"][1]["parameter"]["preSql"] = ["truncate table demo"]
    t.node["script"]["content"] = json.dumps(t.script)
    t.path.write_text(json.dumps(t.spec))
    for group in ("sync", "node"):
        with pytest.raises(ValidationError, match="truncation"):
            t.invoke(group + " plan", "--spec-file", str(t.path))


def test_real_response_shapes(setup):
    t = setup
    t.row["Spec"] = json.dumps(dict(t.spec, kind="CycleWorkflow"))
    saved = t.invoke("node get", "--node-id", "91")
    t.invoke(
        "deployment submit",
        "--node-id",
        "91",
        "--revision",
        saved["revision"],
        "--ack-production",
        "--allow-write",
    )
    t.pipeline["Status"] = "Success"
    t.task["Type"] = "DI"
    t.task["Script"]["Content"] = json.dumps(t.script, indent=2, sort_keys=True)
    assert t.invoke("deployment verify", "--deployment-id", "pub-1")["verified"]
    t.script["steps"].reverse()
    t.task["Script"]["Content"] = json.dumps(t.script)
    assert not t.invoke("deployment verify", "--deployment-id", "pub-1")["verified"]
    t.spec["spec"]["nodes"].append(t.node)
    t.row["Spec"] = json.dumps(dict(t.spec, kind="CycleWorkflow"))
    with pytest.raises(ValidationError):
        t.invoke("node get", "--node-id", "91")


def test_internal_access_error_is_action_specific(setup, monkeypatch):
    from alibabacloud_tea_openapi.client import Client

    from maxc_cli.exceptions import PermissionDeniedError

    def reject(*args):
        exc = RuntimeError("redacted")
        exc.code = "9990030001"
        exc.status_code = 400
        exc.data = {"Message": "ResourceNotAuthorized.Api", "RequestId": "req-denied"}
        raise exc

    monkeypatch.setattr(Client, "call_api", reject)
    t = setup
    flags = ["--spec-file", str(t.path)]
    plan = t.invoke("sync plan", *flags)
    with pytest.raises(PermissionDeniedError) as failure:
        t.invoke("sync create", *flags, "--plan-id", plan["plan_id"], "--force", "--allow-write")
    error = failure.value.to_payload()
    assert "CreateNode" in error.message and "read" not in error.message
    assert error.context["sourceCode"] == "9990030001"
    assert "permission can-i" not in str(error.recovery_steps)


def test_stream_job_and_activation_window(setup):
    t = setup
    for step in t.script["steps"]:
        step.update(stepType="stream", parameter={})
    t.node["script"]["content"] = json.dumps(t.script)
    t.node["instanceMode"] = "Immediately"
    t.node["trigger"].update(startTime="2026-12-29 00:00:00", endTime="2026-12-29 12:59:59")
    t.path.write_text(json.dumps(t.spec))
    t.row["Spec"] = t.path.read_text()
    t.task["InstanceMode"] = "Immediately"
    t.task["Script"]["Content"] = json.dumps(t.script, indent=2)
    t.task["Trigger"].update(StartTime="2026-12-29 00:00:00", EndTime="2026-12-29 00:00:00")
    plan = t.invoke("sync plan", "--spec-file", str(t.path))
    assert plan["proposed"]["reader"] == {"plugin": "stream"}
    saved = t.invoke(
        "sync create",
        "--spec-file",
        str(t.path),
        "--plan-id",
        plan["plan_id"],
        "--force",
        "--allow-write",
    )
    assert saved["verified"] and saved["instance_mode"] == "Immediately"
    t.invoke(
        "deployment submit",
        "--node-id",
        "91",
        "--revision",
        saved["revision"],
        "--ack-production",
        "--allow-write",
    )
    t.pipeline["Status"] = "Success"
    result = t.invoke("deployment verify", "--deployment-id", "pub-1")
    assert not result["verified"] and result["mismatches"] == ["end_time"]
    assert result["end_time_difference"] == {
        "expected": "2026-12-29 12:59:59",
        "actual": "2026-12-29 00:00:00",
    }
    t.task["Trigger"]["EndTime"] = "2026-12-29 12:59:59"
    assert t.invoke("deployment verify", "--deployment-id", "pub-1")["verified"]
    if t.mode == "internal":
        assert t.backend.time.sleep.called
    else:
        t.backend.time.sleep.assert_not_called()


def test_spacing_starts_when_response_arrives(setup):
    t = setup
    # Each completed RPC advances the clock by two seconds.
    t.backend.time.monotonic = lambda: 2.0 * len(t.calls)
    api = t.backend.DevelopmentAPI(t.connection, internal=t.mode == "internal", workspace=17)
    api.pipeline("pub-1")
    api.node(91)
    if t.mode == "internal":
        t.backend.time.sleep.assert_called_once_with(pytest.approx(1.1))
    else:
        t.backend.time.sleep.assert_not_called()


@pytest.mark.parametrize(
    "utc,expected",
    [
        ("04:43:59", "strictly before 2026-12-29T12:44:00+08:00"),
        ("04:44:00", "has passed"),
        ("04:48:57", "has passed"),
        ("05:04:00", "has passed"),
    ],
)
def test_daily_publication_deadline(utc, expected):
    from datetime import datetime

    from maxc_cli.workflows.dw_schedule import schedule_warnings

    node = dict(
        recurrence="Normal",
        instance_mode="Immediately",
        cron="00 54 12 * * ?",
        timezone="Asia/Shanghai",
    )
    now = datetime.fromisoformat(f"2026-12-29T{utc}+00:00")
    (warning,) = schedule_warnings(node, now=now)
    assert expected in warning and "10 minutes" in warning
    assert not schedule_warnings(dict(node, instance_mode="T+1"), now=now)
    assert not schedule_warnings(dict(node, recurrence="Pause"), now=now)
    for override in (
        {"cron": "0 */5 * * * ?"},
        {"timezone": "bad/zone"},
        {"start_time": "2026-12-30 00:00:00"},
    ):
        (generic,) = schedule_warnings({**node, **override}, now=now)
        assert "10 minutes" in generic and "deadline" not in generic and "strictly" not in generic


def test_plan_warns_without_mutating_spec_or_calling_dataworks(setup):
    t = setup
    t.node.update(instanceMode="Immediately", recurrence="Normal")
    t.node["trigger"]["endTime"] = "2026-12-29 23:59:59"
    t.path.write_text(json.dumps(t.spec))
    args = t.parser.parse_args(
        ["dataworks", "sync", "plan", "--workspace-id", "17", "--spec-file", str(t.path), "--json"]
    )
    result = dw.execute(t.app, args)
    assert not t.calls
    assert any("midnight" in w for w in result.agent_hints.warnings)
    assert any("10 minutes" in w for w in result.agent_hints.warnings)
    assert result.data["proposed"]["end_time"] == "2026-12-29 23:59:59"
    assert result.data["plan_id"] == dw.execute(t.app, args).data["plan_id"]


def test_deadline_near_midnight_and_dst():
    from datetime import datetime

    from maxc_cli.workflows.dw_schedule import schedule_warnings

    node = dict(recurrence="Normal", instance_mode="Immediately", timezone="America/New_York")
    now = datetime.fromisoformat("2026-11-01T04:01:00+00:00")
    (early,) = schedule_warnings(dict(node, cron="00 05 00 * * ?"), now=now)
    assert "2026-10-31T23:55:00-04:00" in early and "has passed" in early
    (ambiguous,) = schedule_warnings(dict(node, cron="00 30 01 * * ?"), now=now)
    assert "10 minutes" in ambiguous and "strictly" not in ambiguous


def test_publish_and_resume_recheck_schedule(setup):
    t = setup
    t.node.update(instanceMode="Immediately", recurrence="Normal")
    t.row["Spec"] = json.dumps(t.spec)
    revision = t.invoke("node get", "--node-id", "91")["revision"]
    for action, flags in (
        ("submit", ["--revision", revision, "--node-id", "91"]),
        ("resume", ["--deployment-id", "pub-1", "--stage-code", "DEV"]),
    ):
        args = t.parser.parse_args(
            [
                "dataworks",
                "deployment",
                action,
                "--workspace-id",
                "17",
                *flags,
                "--ack-production",
                "--allow-write",
                "--json",
            ]
        )
        result = dw.execute(t.app, args)
        assert any("10 minutes" in w for w in result.agent_hints.warnings)
    assert [call[0] for call in t.calls].count(t.submit) == 1
    assert [call[0] for call in t.calls].count(t.advance) == 1
