"""Canonical plan inputs and non-sensitive projections of single-node FlowSpec."""

import json
import re
from hashlib import sha256
from pathlib import Path

from ..exceptions import ValidationError


def script_digest(content):
    return (
        sha256(content.encode("utf-8")).hexdigest()
        if isinstance(content, str) and content
        else None
    )


def digest(value):
    return sha256(
        json.dumps(
            value, sort_keys=True, ensure_ascii=False, allow_nan=False, separators=(",", ":")
        ).encode()
    ).hexdigest()


def _pairs(items):
    result = {}
    for key, value in items:
        if key in result:
            raise ValidationError("Duplicate JSON field in DataWorks input.")
        result[key] = value
    return result


def decode(text):
    try:
        obj = json.loads(text, object_pairs_hook=_pairs)
        if isinstance(obj, dict):
            digest(obj)
            return obj
    except (TypeError, ValueError, RecursionError):
        pass
    raise ValidationError("Expected one valid DataWorks JSON object.")


def di_digest(content):
    """GetTask may reorder JSON keys. Preserve array order and field types."""
    try:
        return digest(decode(content))
    except ValidationError:
        return None


def single_node(spec, *, readback=False):
    body = spec.get("spec")
    nodes = body.get("nodes") if isinstance(body, dict) else None
    if (
        spec.get("kind") not in (("Node", "CycleWorkflow") if readback else ("Node",))
        or not isinstance(nodes, list)
        or len(nodes) != 1
        or not isinstance(nodes[0], dict)
    ):
        raise ValidationError("Supply exactly one Node FlowSpec.")
    return nodes[0]


def _check_keys(obj):
    if isinstance(obj, list):
        for item in obj:
            _check_keys(item)
    elif isinstance(obj, dict):
        for key, value in obj.items():
            if re.fullmatch(
                r"(?i)password|passwd|secret|access[_-]?key.*|token|securityToken|jdbcUrl|connectionString",
                key,
            ):
                raise ValidationError(
                    "Reference existing DataWorks data sources without inline credentials."
                )
            _check_keys(value)


def _sync_summary(content):
    script = decode(content)
    _check_keys(script)
    steps = script.get("steps")
    if not isinstance(steps, list) or not all(isinstance(x, dict) for x in steps):
        raise ValidationError("Expected an offline sync script with reader and writer steps.")
    summary = {}
    for role in ("reader", "writer"):
        matches = [x for x in steps if x.get("category") == role]
        if len(matches) != 1:
            raise ValidationError("Expected exactly one reader and one writer.")
        step = matches[0]
        params = step.get("parameter")
        # DataWorks stream reader/writer use inline synthetic records without a data source.
        if step.get("stepType") == "stream" and isinstance(params, dict):
            summary[role] = {"plugin": "stream"}
            continue
        if (
            not isinstance(params, dict)
            or not isinstance(params.get("datasource"), str)
            or not params["datasource"].strip()
        ):
            raise ValidationError("Use a named DataWorks data source for each sync step.")
        if not all(
            isinstance(v, str) and v.strip() for v in (step.get("stepType"), params.get("table"))
        ):
            raise ValidationError("Each sync step needs a plugin and a single table.")
        if role == "writer" and any(
            value
            for key, value in params.items()
            if key.lower() in {"presql", "postsql", "truncate"}
        ):
            raise ValidationError(
                "Writer pre/post SQL and truncation are outside single-node sync creation."
            )
        summary[role] = {
            "source": params["datasource"],
            "plugin": step.get("stepType"),
            "table": params.get("table"),
        }
    return summary


def load_spec(path, node_id, sync):
    try:
        file = Path(path)
        if not file.is_file() or file.stat().st_size > 8 * 1024 * 1024:
            raise ValidationError("Use a regular FlowSpec file up to 8 MiB.")
        spec = decode(file.read_text(encoding="utf-8"))
    except (OSError, UnicodeError) as exc:
        raise ValidationError("Cannot read the UTF-8 FlowSpec.") from exc
    _check_keys(spec)
    node = single_node(spec)
    if not spec.get("version"):
        raise ValidationError("Supply the FlowSpec version.")
    if node_id is None and ("id" in node or "uuid" in node):
        raise ValidationError("Remove existing node identifiers for creation.")
    if node_id is not None and str(node.get("id")) != str(node_id):
        raise ValidationError("The FlowSpec node id must match --node-id.")
    trigger = node.get("trigger")
    script = node.get("script")
    if (
        not isinstance(trigger, dict)
        or trigger.get("type") != "Scheduler"
        or not isinstance(script, dict)
        or not isinstance(script.get("runtime"), dict)
        or node.get("recurrence") not in ("Normal", "Pause", "Skip")
    ):
        raise ValidationError("Set a Scheduler trigger, explicit recurrence and script runtime.")
    values = (
        node.get("name"),
        node.get("owner"),
        trigger.get("cron"),
        trigger.get("timezone"),
        script.get("content"),
        script["runtime"].get("command"),
    )
    if not all(isinstance(v, str) and v.strip() for v in values):
        raise ValidationError(
            "Supply name, owner, cron, timezone, script content and runtime command."
        )
    summary = {
        "name": node["name"],
        "owner": node["owner"],
        "cron": trigger["cron"],
        "timezone": trigger["timezone"],
        "recurrence": node["recurrence"],
        "engine": script["runtime"]["command"],
        "instance_mode": node.get("instanceMode"),
        "start_time": trigger.get("startTime"),
        "end_time": trigger.get("endTime"),
        "script_sha256": script_digest(script["content"]),
    }
    if sync and summary["engine"] != "DI":
        raise ValidationError("Offline sync requires a DI node runtime.")
    if summary["engine"] == "DI":
        if str(script["runtime"].get("commandTypeId", 23)) != "23":
            raise ValidationError("Offline sync uses the DI node type 23.")
        summary.update(_sync_summary(script["content"]))
        summary["di_json_sha256"] = di_digest(script["content"])
    return spec, summary
