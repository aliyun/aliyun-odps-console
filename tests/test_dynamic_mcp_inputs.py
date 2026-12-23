"""Protocol compatibility checks without a live account or model calls."""

from __future__ import annotations

import copy
import json
from io import StringIO
from types import SimpleNamespace

import pytest

from maxc_cli.app import MaxCApp
from maxc_cli.backends.maxagent_mcp import McpError
from maxc_cli.cli import run
from maxc_cli.contracts.mcp_inputs import ASK, JOB, SEARCH, SNAPSHOT
from maxc_cli.state.mcp_inputs import usable
from tests.test_cli_mock import clear_odps_env

pytestmark = pytest.mark.unit


@pytest.fixture
def gateway(tmp_path, monkeypatch):
    clear_odps_env(monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("USERPROFILE", str(tmp_path))  # Path.home() on Windows
    config = tmp_path / "test.yaml"
    config.write_text(
        "default_project: demo\ndefault_region: cn-hangzhou\nmcp:\n  enabled: true\n"
        "auth:\n  access_id: test-only\n  secret_access_key: test-only\n"
        "  endpoint: https://service.example.invalid/api\n"
    )
    schemas = copy.deepcopy(SNAPSHOT)
    gateway = SimpleNamespace(schemas=schemas, calls=[], lists=0, offline=False, config=config)

    def list_tools():
        gateway.lists += 1
        if gateway.offline:
            raise McpError("offline")
        return [{"name": k, "inputSchema": v} for k, v in schemas.items()]

    def call_tool(name, arguments, **kwargs):
        gateway.calls.append((name, arguments))
        return {"structuredContent": {"ok": True, "data": {"query": "x", "answer": "ok"}}}

    def invoke(*args, success=True):
        out = StringIO()
        code = run(["--config", str(config), *args, "--json"], cwd=tmp_path, stdout=out)
        assert (code == 0) == success, out.getvalue()
        return json.loads(out.getvalue())

    client = SimpleNamespace(list_tools=list_tools, call_tool=call_tool)
    monkeypatch.setattr(MaxCApp, "_mcp_client", lambda *a, **kw: client)
    monkeypatch.setattr(
        "maxc_cli.app.OdpsBackend", lambda *a, **kw: SimpleNamespace(supports_remote_jobs=True)
    )
    gateway.invoke = invoke
    return gateway


def test_live_fields_reach_wire_help_and_manifest(gateway, capsys):
    props = gateway.schemas[ASK]["properties"]
    props.update(
        model={"type": "string", "enum": ["m1", "m2"], "description": "Model choice"},
        explain={"type": "boolean"},
        weight={"type": "number", "maximum": 1},
        options={"type": "object"},
        labels={"type": "array"},
    )
    gateway.invoke(
        "knowledge",
        "ask",
        "why",
        "--model",
        "m2",
        "--no-explain",
        "--weight",
        "0.3",
        "--options",
        '{"lang":"zh"}',
        "--labels",
        '["abc"]',
    )
    assert gateway.calls == [
        (
            ASK,
            {
                "question": "why",
                "model": "m2",
                "explain": False,
                "weight": 0.3,
                "options": {"lang": "zh"},
                "labels": ["abc"],
                "region": "cn-hangzhou",
            },
        )
    ]
    with pytest.raises(SystemExit) as exit_info:
        run(["--config", str(gateway.config), "knowledge", "ask", "--help"])
    assert exit_info.value.code == 0
    assert "--model " in capsys.readouterr().out
    cmd = gateway.invoke("agent", "manifest", "--command", "knowledge.ask")["data"]["commands"][0]
    assert cmd["mcp_input_schema"]["properties"]["model"] == props["model"]
    assert any(arg["flags"] == ["--model"] for arg in cmd["arguments"])
    assert gateway.lists == 1
    gateway.invoke("knowledge", "ask", "why", "--weight", "2", success=False)
    assert len(gateway.calls) == 1


def test_search_legacy_and_new_fields_refresh_once(gateway):
    gateway.invoke("knowledge", "search", "sql", "--context-lines", "2")
    assert gateway.calls[-1] == (
        SEARCH,
        {"query": "sql", "region": "cn-hangzhou", "limit": 5, "before_lines": 2, "after_lines": 2},
    )
    gateway.schemas[SEARCH]["properties"]["top_k"] = {"type": "integer"}
    gateway.invoke(
        "knowledge", "search", "sql", "--before-lines", "0", "--after-lines", "4", "--top-k", "7"
    )
    assert gateway.lists == 2
    assert gateway.calls[-1][1]["top_k"] == 7
    gateway.invoke(
        "knowledge", "search", "sql", "--after-lines", "1", "--context-lines", "2", success=False
    )
    assert len(gateway.calls) == 2


def test_gateway_passthrough_and_write_gate(gateway):
    gateway.schemas[JOB]["properties"]["model"] = {"type": "string"}
    args = ["job", "diagnose", "j1", "--project", "demo", "--question", "why"]
    gateway.invoke(*args, success=False)
    assert gateway.lists == 0 and not gateway.calls
    gateway.invoke(
        *args,
        "--allow-write",
        "--model",
        "foo",
        "--constraint",
        "must work",
        "--reference-job",
        "demo",
        "j0",
        "--related-job",
        "demo",
        "j2",
    )
    assert gateway.calls == [
        (
            JOB,
            {
                "project": "demo",
                "instance_id": "j1",
                "question": "why",
                "region": "cn-hangzhou",
                "model": "foo",
                "constraints": ["must work"],
                "reference_job": {"project": "demo", "instance_id": "j0"},
                "related_jobs": [{"project": "demo", "instance_id": "j2"}],
            },
        )
    ]


def test_dynamic_required_and_enhanced(gateway):
    schema = gateway.schemas[ASK]
    schema["required"].append("language")
    schema["properties"]["language"] = {"type": "string"}
    args = ["knowledge", "ask", "x"]
    gateway.invoke(*args, success=False)
    gateway.invoke(*args, "--language", "en", "--model-mode", "enhanced", success=False)
    assert not gateway.calls
    gateway.invoke(*args, "--language", "en", "--model-mode", "enhanced", "--allow-write")
    assert gateway.calls[-1][1]["model_mode"] == "enhanced"


def test_cold_and_warm_fallback_and_identity_isolation(gateway):
    gateway.offline = True
    gateway.invoke("knowledge", "ask", "x", "--max-docs", "2")
    gateway.offline = False
    gateway.schemas[ASK]["properties"]["lang"] = {"type": "string"}
    gateway.invoke("knowledge", "ask", "x", "--lang", "zh")
    gateway.offline = True
    gateway.invoke("knowledge", "ask", "x", "--typo", "zh", success=False)
    gateway.invoke("knowledge", "ask", "x", "--lang", "zh")
    gateway.config.write_text(gateway.config.read_text().replace("test-only", "other"))
    gateway.invoke("knowledge", "ask", "x", "--lang", "zh", success=False)
    assert len(gateway.calls) == 3


@pytest.mark.parametrize(
    "key,field",
    [
        ("allow_write", {"type": "boolean"}),
        ("x", {"$ref": "https://invalid.example/schema"}),
        ("x", {"type": "invalid"}),
        ("x", True),
    ],
)
def test_invalid_schema_cannot_replace_cli_controls(key, field):
    schema = copy.deepcopy(SNAPSHOT[ASK])
    schema["properties"][key] = field
    assert not usable(ASK, schema)


def test_ttl_expiry_preserves_last_good_schema(gateway, monkeypatch):
    from maxc_cli.state import mcp_inputs

    gateway.schemas[ASK]["properties"]["locale"] = {"type": "string"}
    args = ["knowledge", "ask", "x", "--locale", "zh"]
    gateway.invoke(*args)
    monkeypatch.setattr(mcp_inputs, "TTL", -1)
    gateway.offline = True
    gateway.invoke(*args)
    assert gateway.lists == 2
    assert gateway.calls[0] == gateway.calls[1]
    gateway.offline = False
    gateway.schemas[ASK]["properties"]["bad"] = {"$ref": "https://invalid.example"}
    gateway.invoke(*args)
    assert gateway.calls[0] == gateway.calls[2]


def test_structured_job_resolves_local_refs_and_optional_question(gateway, monkeypatch):
    import sys

    schema = gateway.schemas[JOB]
    schema["$defs"] = {"Profile": {"type": "object", "required": ["name"]}}
    schema["properties"]["profile"] = {"$ref": "#/$defs/Profile"}
    body = {"logview_url": "https://example.invalid/demo", "profile": {"name": "demo"}}
    monkeypatch.setattr(sys, "stdin", StringIO(json.dumps(body)))
    gateway.invoke("job", "diagnose", "--stdin", "--allow-write")
    assert gateway.calls == [(JOB, {**body, "region": "cn-hangzhou"})]
    body["profile"] = {}
    monkeypatch.setattr(sys, "stdin", StringIO(json.dumps(body)))
    gateway.invoke("job", "diagnose", "--stdin", "--allow-write", success=False)
    assert len(gateway.calls) == gateway.lists == 1


def test_manifest_refresh_shared_with_help_and_structured_validation(gateway, monkeypatch, capsys):
    import sys

    gateway.invoke("agent", "manifest", "--command", "job.diagnose")
    with pytest.raises(SystemExit):
        run(["--config", str(gateway.config), "job", "diagnose", "--help"])
    assert "--logview-url" in capsys.readouterr().out
    assert gateway.lists == 1 and not gateway.calls
    body = {"logview_url": "https://example.invalid/log", "instance_id": "j1", "project": "demo"}
    monkeypatch.setattr(sys, "stdin", StringIO(json.dumps(body)))
    gateway.invoke("job", "diagnose", "--stdin", "--allow-write", success=False)
    assert not gateway.calls


def _help(gateway, capsys, *args):
    with pytest.raises(SystemExit) as result:
        run(["--config", str(gateway.config), *args, "--help"])
    assert result.value.code == 0
    return capsys.readouterr().out


def test_help_cold_hit_expired_and_fallback(gateway, capsys, monkeypatch):
    from maxc_cli.state import mcp_inputs

    props = gateway.schemas[ASK]["properties"]
    props["new_model"] = {"type": "string"}
    assert "--new-model" in _help(gateway, capsys, "knowledge", "ask")
    assert "--new-model" in _help(gateway, capsys, "knowledge", "ask")
    manifest = gateway.invoke("agent", "manifest")["data"]
    search = next(c for c in manifest["commands"] if c["command"] == "knowledge.search")
    assert next(a for a in search["arguments"] if a["name"] == "limit")["default"] == 5
    assert gateway.lists == 1
    monkeypatch.setattr(mcp_inputs, "TTL", -1)
    props["new_lang"] = {"type": "string"}
    cmd = gateway.invoke("agent", "manifest", "--command=knowledge.ask")["data"]["commands"][0]
    assert "new_lang" in cmd["mcp_input_schema"]["properties"]
    gateway.offline = True
    assert "--new-lang" in _help(gateway, capsys, "knowledge", "ask")
    assert gateway.lists == 3 and not gateway.calls


def test_missing_credentials_and_unrelated_commands_stay_offline(gateway, capsys):
    _help(gateway, capsys, "job", "status")
    _help(gateway, capsys, "agent", "manifest")
    gateway.invoke("agent", "manifest", "--command", "catalog.table.describe")
    gateway.config.write_text("mcp:\n  enabled: true\n")
    assert "--limit" in _help(gateway, capsys, "knowledge", "search")
    gateway.invoke("agent", "manifest")
    assert not gateway.lists and not gateway.calls


def test_slow_discovery_falls_back_without_late_cache_write(gateway, capsys, monkeypatch):
    import threading
    import time

    from maxc_cli import mcp_discovery

    entered = threading.Event()
    release = threading.Event()
    workers = []

    def slow_client(*a, **kw):
        workers.append(threading.current_thread())
        entered.set()
        release.wait(6)
        return SimpleNamespace(list_tools=lambda: [{"name": JOB, "inputSchema": SNAPSHOT[JOB]}])

    monkeypatch.setattr(MaxCApp, "_mcp_client", slow_client)
    assert mcp_discovery.HELP_TIMEOUT == 2
    start = time.monotonic()
    try:
        assert "--question" in _help(gateway, capsys, "job", "diagnose")
        assert entered.is_set() and time.monotonic() - start < 3.5
    finally:
        release.set()
        for worker in workers:
            worker.join(2)
    assert not list(gateway.config.parent.rglob("mcp-inputs/*.json"))
