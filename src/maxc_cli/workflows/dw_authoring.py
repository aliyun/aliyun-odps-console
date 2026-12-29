"""Shared DataWorks plans, development writes and single-stage production publication."""

import json
import os
import re

from ..auth.providers import resolve_auth_connection
from ..backends.dw_authoring import DevelopmentAPI
from ..contracts.dw_authoring import (
    decode,
    di_digest,
    digest,
    load_spec,
    script_digest,
    single_node,
)
from ..exceptions import BackendConnectionError, MaxCError, ValidationError
from ..state.permissions import ensure_private_directory, open_private_file
from .dataworks import _emit
from .dw_schedule import schedule_warnings

_IDENTIFIER = r"[a-zA-Z0-9][a-zA-Z0-9._:-]{0,127}"


def _inspect(api, node_id):
    record = api.node(node_id)
    spec = decode(record.get("Spec"))
    node = single_node(spec, readback=True)
    if str(node.get("id", node_id)) != str(node_id):
        raise BackendConnectionError("FlowSpec does not match the requested node.")
    trigger = node.get("trigger") or {}
    script = node.get("script") or {}
    if not isinstance(trigger, dict) or not isinstance(script, dict):
        raise BackendConnectionError("Malformed DataWorks node.")
    runtime = script.get("runtime") or {}
    engine = runtime.get("command") if isinstance(runtime, dict) else None
    return {
        "node_id": node_id,
        "engine": engine,
        "di_json_sha256": di_digest(script.get("content")) if engine == "DI" else None,
        "instance_mode": node.get("instanceMode"),
        "start_time": trigger.get("startTime"),
        "end_time": trigger.get("endTime"),
        "revision": digest(
            [_scope(api), node_id, spec, record.get("ModifyTime"), record.get("Owner")]
        ),
        "name": record.get("Name") or node.get("name"),
        "owner": str(record.get("Owner") or node.get("owner") or ""),
        "cron": trigger.get("cron"),
        "timezone": trigger.get("timezone"),
        "recurrence": node.get("recurrence"),
        "script_sha256": script_digest(script.get("content")),
        "task_id": record.get("TaskId"),
    }


def _scope(api):
    return [api.version, api.endpoint, api.region, api.workspace]


def _develop(api, args, group, action):
    node_id = getattr(args, "node_id", None)
    if action == "get":
        return _inspect(api, node_id)
    spec, summary = load_spec(args.spec_file, node_id, group == "sync")
    current = _inspect(api, node_id) if node_id else None
    if current and current["owner"] != summary["owner"]:
        raise ValidationError("Node ownership changes are outside this workflow.")
    plan = digest([_scope(api), api.account.access_id, group, node_id, current, spec])
    if action == "plan":
        return {
            "plan_id": plan,
            "node_id": node_id,
            "operation": "update" if current else "create",
            "current": current,
            "proposed": summary,
            "remote_verified": False,
        }
    if plan != args.plan_id:
        raise ValidationError(
            "Plan mismatch. Recheck the identity, workspace, file and remote revision."
        )
    identifier = api.save(spec, node_id)
    try:
        saved = _inspect(api, identifier)
    except MaxCError as exc:
        exc.context = {**(exc.context or {}), "node_id": identifier, "write_acknowledged": True}
        exc.suggestion = "Read this IDE node with dataworks node get. Do not repeat the write."
        raise
    fields = ["name", "owner", "cron", "timezone", "recurrence", "engine"]
    fields.extend(k for k in ("instance_mode", "start_time", "end_time") if summary.get(k))
    fields.append("di_json_sha256" if summary.get("di_json_sha256") else "script_sha256")
    differences = [key for key in fields if saved.get(key) != summary[key]]
    return {
        **saved,
        "write_acknowledged": True,
        "verified": not differences,
        "mismatches": differences,
        "verified_fields": fields,
        "published": False,
    }


def _receipt_path(app, api, identifier):
    return (
        app.config.state_dir
        / "dataworks-publications"
        / (digest([_scope(api), identifier]) + ".json")
    )


def _submit(app, api, args, warnings):
    snapshot = _inspect(api, args.node_id)
    if snapshot["revision"] != args.revision:
        raise ValidationError("The IDE node changed. Review its latest revision before submitting.")
    if not all(snapshot.get(k) for k in ("name", "owner", "cron", "recurrence", "script_sha256")):
        raise ValidationError("Only a complete periodic node can be published.")
    directory = app.config.state_dir / "dataworks-publications"
    ensure_private_directory(directory, secure_existing=True)
    warnings.extend(schedule_warnings(snapshot))
    identifier = api.submit(args.node_id)
    if not isinstance(identifier, str) or not re.fullmatch(_IDENTIFIER, identifier):
        raise BackendConnectionError(
            "Submission outcome unknown. Inspect publications without resubmitting.",
            context=api.sources[-1],
        )
    path = _receipt_path(app, api, identifier)
    try:
        fd = open_private_file(path, os.O_WRONLY | os.O_EXCL, create=True)
        with os.fdopen(fd, "w", encoding="utf-8") as out:
            json.dump(snapshot, out)
    except OSError as exc:
        raise BackendConnectionError(
            "Publication submitted but receipt unavailable. Query status without resubmitting.",
            context={"deployment_id": identifier, "node_id": args.node_id},
        ) from exc
    return {
        "deployment_id": identifier,
        "node_id": args.node_id,
        "submitted": True,
        "verified": False,
    }


def _verify(api, snapshot, current):
    task_id = current.get("task_id")
    if not task_id:
        return {"verified": False, "reason": "No scheduler task ID on the published node."}
    task = api.production(task_id)
    trigger = task.get("Trigger") or {}
    script = task.get("Script") or {}
    if not isinstance(trigger, dict) or not isinstance(script, dict):
        raise BackendConnectionError("Malformed production task.")
    observed = {
        "name": task.get("Name"),
        "owner": str(task.get("Owner")),
        "cron": trigger.get("Cron"),
        "recurrence": trigger.get("Recurrence"),
        "script_sha256": script_digest(script.get("Content")),
    }
    # For older receipts only use new fields if the complete revision is unchanged.
    if current["revision"] == snapshot["revision"]:
        snapshot = {**current, **snapshot}
    for field, value in (
        ("instance_mode", task.get("InstanceMode")),
        ("start_time", trigger.get("StartTime")),
        ("end_time", trigger.get("EndTime")),
    ):
        if snapshot.get(field):
            observed[field] = value
    if snapshot.get("engine") == "DI" and snapshot.get("di_json_sha256"):
        observed["engine"] = task.get("Type")
        del observed["script_sha256"]
        observed["di_json_sha256"] = di_digest(script.get("Content"))
    differences = [key for key, value in observed.items() if snapshot.get(key) != value]
    if snapshot.get("task_id") and str(snapshot["task_id"]) != str(task_id):
        differences.append("task_id")
    details = {}
    if "end_time" in differences:
        actual = observed["end_time"]
        details["end_time_difference"] = {
            "expected": snapshot["end_time"],
            "actual": actual if isinstance(actual, str) else None,
        }
    return {
        **details,
        "task_id": task_id,
        "verified": not differences,
        "mismatches": differences,
        "verified_fields": list(observed),
        "all_attributes_verified": False,
        "execution_verified": False,
    }


def _publish(app, api, args, action, warnings):
    if action == "submit":
        return _submit(app, api, args, warnings)
    identifier = args.deployment_id
    if not re.fullmatch(_IDENTIFIER, identifier):
        raise ValidationError("Invalid publication ID.")
    pipeline = api.pipeline(identifier)
    stages = pipeline.get("Stages") or []
    if not isinstance(stages, list) or not all(isinstance(s, dict) for s in stages):
        raise BackendConnectionError("Invalid publication stages.")
    state = {
        "deployment_id": identifier,
        "pipeline_status": pipeline.get("Status"),
        "deployed": pipeline.get("Status") == "Success",
        "verified": False,
        "stages": [{key: s.get(key) for key in ("Code", "Status", "Step", "Type")} for s in stages],
    }
    if action == "status" or (action == "verify" and not state["deployed"]):
        return state
    try:
        fd = open_private_file(_receipt_path(app, api, identifier), os.O_RDONLY)
        with os.fdopen(fd, encoding="utf-8") as f:
            snapshot = json.load(f)
    except (OSError, ValueError) as exc:
        raise ValidationError(
            "Use the original submission receipt. Only status is available without it."
        ) from exc
    if (
        not isinstance(snapshot, dict)
        or not isinstance(snapshot.get("node_id"), int)
        or not snapshot.get("revision")
    ):
        raise ValidationError("Invalid publication receipt. Use deployment status.")
    current = _inspect(api, snapshot["node_id"])
    state["node_id"] = snapshot["node_id"]
    if action == "verify":
        state.update(_verify(api, snapshot, current))
        if "end_time_difference" in state:
            warnings.append(
                "Production end_time differs from the reviewed schedule. Inspect "
                "end_time_difference and the scheduled instance before any further write. "
                "A mismatch alone does not mean the run was skipped. Do not auto-republish."
            )
        return state
    if current["revision"] != snapshot["revision"]:
        raise ValidationError(
            "Development revision changed since submission. Inspect the original publication."
        )
    pending = [s for s in stages if s.get("Status") != "Success"]
    if (
        state["pipeline_status"] not in ("Init", "Running")
        or not pending
        or pending[0].get("Status") != "Init"
        or pending[0].get("Code") != args.stage_code
    ):
        raise ValidationError("Only the next pending stage can advance. Check deployment status.")
    warnings.extend(schedule_warnings(current))
    try:
        api.advance(identifier, args.stage_code)
    except MaxCError as exc:
        exc.context = {
            **(exc.context or {}),
            "deployment_id": identifier,
            "stage_code": args.stage_code,
        }
        exc.suggestion = "Observe the original publication with dataworks deployment status before further writes."
        raise
    return {"deployment_id": identifier, "stage_submitted": args.stage_code, "verified": False}


def execute(app, args):
    command = args.resolved_command
    _, group, action = command.split(".")
    connection = resolve_auth_connection(app.config, cache=app._lazy_cache, require_project=False)
    api = DevelopmentAPI(
        connection, internal=app.config.mode == "internal", workspace=args.workspace_id
    )
    warnings = []
    if group == "deployment":
        data = _publish(app, api, args, action, warnings)
    else:
        data = _develop(api, args, group, action)
        target = data.get("proposed", data)
        if action == "plan" and data.get("current"):
            target = {**target, "task_id": data["current"].get("task_id")}
        warnings.extend(schedule_warnings(target))
    data.update(workspace_id=args.workspace_id, mode=app.config.mode, sources=api.sources)
    if (
        action in ("save", "create", "verify")
        and not data.get("verified")
        and not (action == "verify" and data.get("mismatches") == ["end_time"])
    ):
        warnings.append(
            "Requested fields are not verified. Inspect the original object before proceeding."
        )
    return _emit(
        app,
        command,
        data,
        {"version": api.version, "workspace_id": api.workspace, "requests": api.sources},
        warnings,
    )
