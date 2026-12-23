"""Best-effort discovery for the three MaxC-owned tool bindings."""

from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
import time
from pathlib import Path

from ..contracts.mcp_inputs import ASK, JOB, SEARCH, SNAPSHOT

TTL = 3600
MAX_BYTES = 256 * 1024
RESERVED = {
    "source",
    "native_rules",
    "diagnosis_id",
    "constraint",
    "related_job",
    "context_lines",
    "config",
    "allow_write",
    "help",
    "json",
    "stdin",
    "file",
    "stream",
    "version",
    "user_agent",
    "format",
    "job_id",
}


def _safe_tree(value, depth=0):
    if depth > 24:
        return False
    if isinstance(value, list):
        return all(_safe_tree(item, depth + 1) for item in value)
    if isinstance(value, dict):
        return all(
            k not in {"$ref", "$dynamicRef", "$recursiveRef", "$id", "pattern", "patternProperties"}
            and _safe_tree(v, depth + 1)
            for k, v in value.items()
        )
    return True


def usable(name, schema):
    from jsonschema import Draft202012Validator
    from jsonschema.exceptions import SchemaError

    if not isinstance(schema, dict) or schema.get("type") != "object" or not _safe_tree(schema):
        return False
    if len(json.dumps(schema, allow_nan=False)) > MAX_BYTES:
        return False
    props = schema.get("properties")
    core = {ASK: {"question"}, SEARCH: {"query"}, JOB: {"project", "instance_id", "logview_url"}}[
        name
    ]
    if not isinstance(props, dict) or not core <= props.keys() or len(props) > 128:
        return False
    flags = set()
    for key, field in props.items():
        if (
            not re.fullmatch("[a-zA-Z][a-zA-Z0-9_]{0,63}", key)
            or key in RESERVED
            or not isinstance(field, dict)
            or not isinstance(field.get("description", ""), str)
        ):
            return False
        if any(ord(c) < 32 and c not in "\r\n\t" for c in field.get("description", "")):
            return False
        expected = SNAPSHOT[name]["properties"].get(key, {}).get("type")
        kind = field.get("type")
        if isinstance(kind, list) and "null" in kind and len(kind) == 2:
            kind = next((k for k in kind if k != "null"), None)
        if expected and kind != expected:
            return False
        flag = key.replace("_", "-")
        names = {flag, "no-" + flag} if kind == "boolean" else {flag}
        if flags & names:
            return False
        flags.update(names)
    try:
        Draft202012Validator.check_schema(schema)
    except SchemaError:
        return False
    return True


def cache_path(config):
    from ..auth.settings import resolve_odps_settings
    from ..backends.maxagent_mcp import resolve_endpoint

    endpoint = resolve_endpoint(config.default_region, config.mcp.endpoint)
    settings, _, _ = resolve_odps_settings(config, derive_endpoint=False)
    # No persistent cross-invocation reuse when the principal cannot be identified.
    if not settings.get("access_id"):
        return None
    key = [
        endpoint,
        config.default_region,
        config.mode,
        settings.get("provider"),
        settings.get("endpoint"),
        settings["access_id"],
    ]
    digest = hashlib.sha256(json.dumps(key).encode()).hexdigest()
    return Path.home() / ".maxc" / "cache" / "mcp-inputs" / (digest + ".json")


def read_cached(path):
    try:
        if not path or not path.is_file() or path.stat().st_size > MAX_BYTES:
            return {}
        records = json.loads(path.read_text(encoding="utf-8"))
        return {k: v for k, v in records.items() if k in SNAPSHOT and usable(k, v)}
    except (OSError, ValueError, AttributeError, RecursionError):
        return {}


def _write(path, records):
    if not path:
        return
    payload = json.dumps(records, allow_nan=False).encode()
    if len(payload) > MAX_BYTES:
        return
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    handle = tempfile.NamedTemporaryFile(dir=path.parent, delete=False)
    try:
        with handle:
            handle.write(payload)
        os.replace(handle.name, path)
    finally:
        Path(handle.name).unlink(missing_ok=True)


def _expand_local_refs(schema):
    """Inline acyclic local definitions only. Never fetch a remote reference."""
    budget = 8192

    def expand(node, depth=0):
        nonlocal budget
        budget -= 1
        if depth > 24 or budget < 0:
            raise ValueError("Schema too complex")
        if isinstance(node, list):
            return [expand(value, depth + 1) for value in node]
        if not isinstance(node, dict):
            return node
        result = {}
        if "$ref" in node:
            ref = node["$ref"]
            if not isinstance(ref, str) or not re.fullmatch(
                r"#/(?:[$]defs|definitions)/[^/]+", ref
            ):
                raise ValueError("Unsupported reference")
            _, definitions, key = ref.split("/")
            result = expand(schema[definitions][key], depth + 1)
            if not isinstance(result, dict):
                raise ValueError("Invalid definition")
        for key, value in node.items():
            if key not in {"$ref", "$defs", "definitions"}:
                result[key] = expand(value, depth + 1)
        return result

    return expand(schema)


def update_cache(path, previous, fresh):
    if not fresh:
        return previous
    merged = {**previous, **fresh}
    try:
        _write(path, merged)
    except OSError:
        pass
    return merged


def discover(client, path, previous):
    from ..backends.maxagent_mcp import McpError

    try:
        tools = client.list_tools()
        fresh = {}
        for name in SNAPSHOT:
            matches = [
                t.get("inputSchema") for t in tools if isinstance(t, dict) and t.get("name") == name
            ]
            if len(matches) != 1:
                continue
            try:
                candidate = _expand_local_refs(matches[0])
                if usable(name, candidate):
                    fresh[name] = candidate
            except (KeyError, TypeError, ValueError, RecursionError):
                continue
        return update_cache(path, previous, fresh)
    except (McpError, OSError, ValueError, TypeError, RecursionError):
        pass
    return previous


def needs_refresh(path, records, tool, unknown):
    if unknown or not path or tool not in records:
        return True
    try:
        return time.time() - path.stat().st_mtime > TTL
    except OSError:
        return True


def structured_schema(app, request, fallback):
    # Wait until after parsing stdin/file to keep native rules off the MCP route.
    path = cache_path(app.config)
    records = read_cached(path)
    if needs_refresh(path, records, JOB, request.keys() - fallback["properties"].keys()):
        client = app._mcp_client(require_enabled=False)
        app.discovered_mcp_client = client
        records = discover(client, path, records)
    return records.get(JOB, fallback)
