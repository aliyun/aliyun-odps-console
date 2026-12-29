#!/usr/bin/env python3
"""Accept every command from an installed or bundled MaxC executable."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import subprocess
import sys
import tempfile
from contextlib import ExitStack
from pathlib import Path
from urllib.parse import urlsplit

from release_e2e.fe_ops import SCHEMA_PROJECT
from release_e2e.pop import control_plane_commands, pop_proxy
from release_e2e.services import JOB_WINDOW, JOB_WINDOW_OUTCOMES, PROJECT, emulator, fixtures
from release_e2e.upgrade import isolated_env, require


class Commands:
    def __init__(self, executable, home, config, certificate):
        self.executable = executable
        self.home = home
        self.config = config
        self.env = isolated_env(home)
        self.env.update({"MAXC_CONFIG": str(config), "SSL_CERT_FILE": str(certificate), "CODEX_HOME": str(home / ".codex")})
        self.attempted = set()
        self.failures = {}

    def process(self, command, argv, *, input_text=None, config=None):
        self.attempted.add(command)
        env = self.env | ({"MAXC_CONFIG": str(config)} if config is not None else {})
        return subprocess.run(
            [str(self.executable), *argv], cwd=self.home, env=env,
            input=input_text, capture_output=True, text=True, encoding="utf-8", timeout=35,
        )

    def fail(self, name, detail):
        self.failures.setdefault(name, []).append(detail)
        print(f"FAIL {name}: {detail}", file=sys.stderr, flush=True)

    def expect(self, name, condition, detail):
        if not condition:
            self.fail(name, detail)

    def call(self, name, *argv, config=None, statuses=("success",), keys=(), input_text=None):
        try:
            result = self.process(name, [*name.split("."), *map(str, argv), "--json"],
                                  config=config, input_text=input_text)
            payload = json.loads(result.stdout)
        except (OSError, ValueError, subprocess.TimeoutExpired) as exc:
            self.fail(name, type(exc).__name__)
            return {}
        data = payload.get("data") or {}
        if result.returncode != 0 or payload.get("status") not in statuses:
            error = payload.get("error") or {}
            self.fail(name, f"exit={result.returncode} status={payload.get('status')} {error.get('code', '')} {str(error.get('message', ''))[:300]}")
        else:
            self.expect(name, all(key in data for key in keys), f"Output missing one of {keys}")
        return data


def local_commands(cli, endpoint):
    cli.call("agent.context", keys=("context",))
    skill_info = cli.call("agent.skill.info", keys=("skill_path",))
    cli.expect("agent.skill.info", skill_info.get("skill_exists") is True, "The bundled skill is missing")
    skill = cli.home / "skill"
    installed_skill = cli.call("agent.skill.install", "codex", "--dir", skill, keys=("install_path",))
    cli.expect("agent.skill.install", (skill / "SKILL.md").is_file(), "Skill install did not write SKILL.md")
    skill_path = cli.call("agent.skill.path", "codex", "--dir", skill, keys=("path",))
    cli.expect("agent.skill.path", skill_path.get("path") == installed_skill.get("install_path"),
               "Skill path did not report the explicit installation directory")
    cli.call("agent.skill.list")
    cli.call("agent.skill.diff", "codex", "--dir", skill)
    cli.call("agent.skill.update", "codex", "--dir", skill)
    cli.call("agent.skill.uninstall", "codex", "--dir", skill, "--force")
    cli.expect("agent.skill.uninstall", not (skill / "SKILL.md").exists(), "Skill uninstall left the installed SKILL.md")

    login_config = cli.home / "login.yaml"
    cli.call("auth.login", "--access-id", "fixture", "--secret-access-key", "fixture",
             "--project", PROJECT, "--endpoint", endpoint, "--no-validate", config=login_config)
    cli.expect("auth.login", login_config.is_file(), "Login did not save the selected configuration")
    cli.call("auth.login-external", "--process-command", "fixture-credential",
             "--project", PROJECT, "--endpoint", endpoint, "--no-validate", config=login_config)
    cli.call("auth.login-proxy", "--project", PROJECT, "--endpoint", endpoint,
             "--no-validate", config=login_config)
    cli.call("auth.logout", config=login_config)

    session_config = cli.home / "session.yaml"
    session_config.write_bytes(cli.config.read_bytes())
    cli.call("session.set", "--project", "fixture_session", "--schema", "default", config=session_config)
    shown = cli.call("session.show", config=session_config, keys=("project",))
    cli.expect("session.show", shown.get("project", {}).get("value") == "fixture_session", "Session override was not persisted")
    cli.call("session.reset", config=session_config)
    shown = cli.call("session.show", config=session_config)
    cli.expect("session.reset", shown.get("project", {}).get("value") == PROJECT, "Session unset did not restore the authenticated project")


def function_preflight(cli, traffic):
    name = "catalog.function.publish"
    source = b"class Upper: pass\n"
    (cli.home / "fixture_udf.py").write_bytes(source)
    argv = ["fixture_upper", "--project", PROJECT, "--schema", "default",
            "--class-name", "fixture_udf.Upper", "--file", "fixture_udf.py"]
    start = len(traffic)
    plan = cli.call(name, *argv, "--dry-run")
    digest = hashlib.sha256(source).hexdigest()
    cli.expect(name, plan.get("sha256") == digest and plan.get("result") == "would_create"
               and plan.get("observed") == "absent", "Wrong publication plan or digest")
    denied = cli.process(name, [*name.split("."), *argv, "--sha256", digest, "--json"])
    cli.expect(name, denied.returncode == 2 and "WRITE_OPT_IN_REQUIRED" in denied.stdout,
               "Publication without --allow-write must be rejected")
    cli.expect(name, all(method == "GET" for method, _, _ in traffic[start:]),
               "Publication preflight or rejected write sent a mutation")


def data_commands(cli):
    identity = cli.call("auth.whoami", keys=("identity",)).get("identity", {})
    cli.expect("auth.whoami", identity.get("authenticated") is True and identity.get("validation_status") == "verified", "Fixture identity did not pass online verification")
    permission = cli.call("permission.can-i", "--table", "demo", "--operation", "Select", keys=("authorization",))
    cli.expect("permission.can-i", permission.get("authorization", {}).get("allowed") is True, "Fixture table permission was not returned")
    doctor = cli.call("agent.doctor", "--online", keys=("ready",))
    cli.expect("agent.doctor", doctor.get("ready") is True, "The fixture was not reported ready")

    for command, argv, key in (
        ("project.list", [], "projects"),
        ("catalog.table.list", [], "tables"),
        ("catalog.function.list", [], "functions"),
        ("catalog.function.describe", ["fixture_fn"], "function"),
        ("catalog.table.describe", ["demo"], "table"),
        ("catalog.partition.list", ["events"], "partitions"),
        ("catalog.partition.latest", ["events"], "partition"),
        ("catalog.table.freshness", ["events"], "freshness"),
    ):
        result = cli.call(command, *argv, keys=(key,))
        if command == "catalog.schema.list":
            cli.expect(command, result.get("namespace_model") == "2-tier" and result.get("schemas") == [],
                       "The two-tier fixture must not expose schemas")

    for project, model, expected in ((PROJECT, "2-tier", []), (SCHEMA_PROJECT, "3-tier", [{"name": "default"}])):
        data = cli.call("catalog.schema.list", "--project", project, keys=("schemas", "namespace_model"))
        cli.expect("catalog.schema.list", data.get("namespace_model") == model and data.get("schemas") == expected,
                   f"Incorrect schema listing for {model} project")

    for command, section in (("catalog.table.describe", "structure"), ("catalog.table.freshness", "freshness")):
        batch = cli.call(command, "--project", PROJECT, "--table", "demo", "--table", "events",
                         "--section", section, keys=("items", "complete"))
        rows = batch.get("items") or []
        cli.expect(command, batch.get("complete") is True
                   and [row["target"]["name"] for row in rows] == ["demo", "events"]
                   and all(section in row["sections"] and not row["errors"] for row in rows),
                   "Batch flags must return the requested section for each table in order")

    cli.call("catalog.cache.build", keys=("cached_tables",))
    cli.call("catalog.cache.status", "--build-id", keys=("found",))
    cli.call("catalog.cache.status", keys=("table_count",))
    cli.call("catalog.table.search", "demo", keys=("search",))
    cli.call("catalog.column.search", "id", keys=("search",))
    cli.call("semantic.annotation.set", "demo", "--desc", "fixture semantic description", "--allow-write")
    cli.call("semantic.annotation.get", "demo")
    cli.call("semantic.annotation.list-missing")
    cli.call("semantic.annotation.clear", "demo", "--allow-write")
    cli.call("catalog.cache.clear", "--force")

    sample = cli.call("data.sample", "events", "--rows", "1", "--partition", "ds=20260915", keys=("sample",))
    rows = sample.get("sample", {}).get("rows") or [{}]
    cli.expect("data.sample", rows[0].get("id") == 3, "The sampled partition returned the wrong row")
    cli.call("data.profile", "events", "--partition", "ds=20260915", keys=("profile",))
    source = cli.home / "upload.csv"
    source.write_text("id,name,amount,active\n99,fixture,12.30,true\n", encoding="utf-8")
    upload = cli.call("data.upload", "demo", "--file", source, "--allow-write")
    cli.expect("data.upload", upload.get("rows_written") == 1, "Upload did not commit the fixture row")
    target = cli.home / "download.csv"
    cli.call("data.download", "demo", "--output", target)
    if target.is_file():
        original = target.read_bytes()
        collision = cli.process("data.download", ["data", "download", "demo", "--output", str(target), "--json"])
        cli.expect("data.download", collision.returncode != 0 and target.read_bytes() == original,
                   "Refusing to overwrite did not preserve the previous file")
        cli.call("data.download", "demo", "--output", target, "--overwrite")
        with target.open(encoding="utf-8") as stream:
            rows = list(csv.DictReader(stream))
        cli.expect("data.download", any(row.get("id") == "99" for row in rows), "Download did not return the uploaded row")
    else:
        cli.fail("data.download", "Download did not create a CSV file")


def windowed_job_list(cli):
    no_child = cli.process("job.list", ["job", "list", "--parent", "root", "--json"])
    cli.expect("job.list", no_child.returncode == 1 and "VALIDATION_ERROR" in no_child.stdout,
               "A parent-only filter must not broaden the job list")
    args = ("--project", PROJECT, "--start", JOB_WINDOW[0], "--end", JOB_WINDOW[1], "--limit", "50")
    result = cli.call("job.list", *args, keys=("runs", "provenance"))
    cli.expect("job.list", result.get("provenance", {}).get("action") == "ListInstances"
               and result.get("total") == len(JOB_WINDOW_OUTCOMES),
               "Project job window did not return the expected FE instances")
    for status in JOB_WINDOW_OUTCOMES:
        result = cli.call("job.list", *args, "--status", status, keys=("runs",))
        runs = [(row["jobRef"]["instanceId"], row["status"]) for row in result.get("runs", [])]
        cli.expect("job.list", runs == [(f"window-job-{status}", status)],
                   f"FE job status filter {status} returned the wrong outcome")


def job_commands(cli):
    result = cli.call("query.run", "--stdin", input_text="SELECT 7 AS e2e_value",
                      keys=("result",)).get("result", {})
    cli.expect("query.run", result.get("rows") == [{"e2e_value": 7}], "SELECT 7 did not return the expected row")
    cli.call("query.cost", "--stdin", input_text="SELECT 7 AS e2e_value", keys=("analysis",))
    cli.call("query.explain", "SELECT 7 AS e2e_value", keys=("analysis",))
    cli.call("query.validate", "SELECT 7 AS e2e_value")
    preview = cli.process("data.preview", ["data", "preview", "--stdin", "--json"],
                          config=cli.home / "preview.yaml",
                          input_text=json.dumps({"project": PROJECT, "table": "demo", "schemaName": "default", "maxItem": 1}))
    data = json.loads(preview.stdout).get("data") or {}
    cli.expect("data.preview", preview.returncode == 0 and data.get("returnedRows") == 1
               and data["value"]["rows"] == [{"values": ["1", "alpha", "10.5", "true"]}],
               "Tunnel preview did not return the bounded fixture row")

    job = cli.call("query.submit", "--stdin", input_text="SELECT 13 AS job_value",
                   statuses=("pending", "success"), keys=("job_id",))
    job_id = job.get("job_id", "fixture_missing_job")
    for cmd, key in (
        ("job.status", "job"),
        ("job.wait", "result"),
        ("job.result", "result"),
        ("job.diagnose", "diagnosis"),
        ("job.task.detail", "detail"),
        ("job.task.summary", "summary"),
        ("job.worker.list", "workers"),
    ):
        payload = cli.call(cmd, job_id, keys=(key,))
        if cmd == "job.result":
            cli.expect(cmd, payload.get("result", {}).get("rows") == [{"job_value": 13}], "Job results changed")
    worker = cli.call("job.worker.log", job_id, "fixture_worker_log", keys=("content",))
    cli.expect("job.worker.log", worker.get("content") == "fixture worker log", "Incorrect worker log")
    cli.call("job.list", keys=("jobs",))
    windowed_job_list(cli)
    cancel = cli.call("query.submit", "SELECT 14 AS cancel_value", statuses=("pending", "success"))
    cancel_id = cancel.get("job_id", "fixture_missing_job")
    cli.call("job.cancel", cancel_id, "--allow-write", statuses=("success", "pending"))
    try:
        readback = cli.process("job.status", ["job", "status", cancel_id, "--json"])
        terminal = json.loads(readback.stdout)
        job_data = terminal.get("data") or {}
        cli.expect("job.cancel", readback.returncode == 0 and terminal.get("status") == "success"
                   and (job_data.get("job") or job_data).get("status") == "cancelled",
                   "Cancellation was not visible in job status")
    except (ValueError, OSError, subprocess.TimeoutExpired) as exc:
        cli.fail("job.cancel", type(exc).__name__)
    return job_id


def local_business_commands(cli):
    vector = cli.home / "vector-request.json"
    vector.write_text(json.dumps({
        "user_input": {
            "base_table": "test_project.default.embeddings", "base_vector_col": "embedding", "base_id_col": "id",
            "query_table": "test_project.default.query_vectors", "query_vector_col": "embedding", "query_id_col": "id",
            "distance_type": "cosine", "topK": 10,
            "base_table_ddl": ("CREATE TABLE test_project.default.embeddings (id BIGINT, embedding ARRAY<FLOAT>) "
                               "STORED AS ALIORC TBLPROPERTIES ('transactional'='true','table.format.version'='2')"),
        },
        "data_probe": {"base_rows": 1000000, "dim": 128},
        "draft_context": {"shadow_table": "test_project.default.shadow", "index_name": "fixture_hgraph"},
    }), encoding="utf-8")
    plan = cli.call("optimize.vector-index.plan", "--file", vector, keys=("recommendation", "sql_draft"))
    cli.expect("optimize.vector-index.plan", (plan.get("recommendation") or {}).get("ef_search", 0) >= 10
               and "fixture_hgraph" in json.dumps(plan.get("sql_draft")), "Invalid offline HGraph result")


def ram_package_commands(cli):
    options = json.loads(cli.config.read_text(encoding="utf-8"))
    for field in ("provider", "access_id", "secret_access_key"):
        del options["auth"][field]
    config = cli.home / "ram.yaml"
    config.write_text(json.dumps(options), encoding="utf-8")
    original = cli.env
    cli.env = {**original, "ALIBABA_CLOUD_ACCESS_KEY_ID": "fixture",
               "ALIBABA_CLOUD_ACCESS_KEY_SECRET": "fixture", "ALIBABA_CLOUD_SECURITY_TOKEN": "fixture-ram",
               "MAXCOMPUTE_ACCOUNT_ID": "123456"}
    try:
        identity = cli.call("auth.whoami", config=config, keys=("identity",)).get("identity", {})
        cli.expect("auth.whoami", identity.get("principal_id") == "p4_987" and identity.get("account_id") is None,
                   "The RAM principal must stay distinct from the account")
        packages = cli.call("semantic.package.list", config=config, keys=("semanticSpecs",))
        cli.expect("semantic.package.list", [s.get("specName") for s in packages.get("semanticSpecs", [])] == ["fixture_spec"],
                   "Did not read the package in the configured account")
    finally:
        cli.env = original


def remote_commands(cli):
    ask = cli.call("knowledge.ask", "How do I list tables?", keys=("answer",))
    cli.expect("knowledge.ask", ask.get("answer", {}).get("text") == "A fixture answer", "MCP answer was not preserved")
    search = cli.call("knowledge.search", "show tables", keys=("search",))
    matches = search.get("search", {}).get("matches") or [{}]
    cli.expect("knowledge.search", matches[0].get("uri") == "https://example.invalid/tables", "MCP search result was not preserved")
    try:
        initialize = {"jsonrpc": "2.0", "id": 1, "method": "initialize",
                      "params": {"protocolVersion": "2024-11-05", "capabilities": {}}}
        list_tools = {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}
        initialized = {"jsonrpc": "2.0", "method": "notifications/initialized"}
        input_text = "\n".join(map(json.dumps, (initialize, initialized, list_tools))) + "\n"
        result = cli.process("agent.mcp.serve", ["agent", "mcp", "serve"], input_text=input_text)
        frames = {frame["id"]: frame for frame in map(json.loads, result.stdout.splitlines())}
        tools = frames.get(2, {}).get("result", {}).get("tools", [])
        cli.expect("agent.mcp.serve", result.returncode == 0 and bool(frames.get(1, {}).get("result")) and bool(tools),
                   f"MCP stdio served no tools (exit {result.returncode}): {result.stderr[:450]}")
    except (ValueError, OSError, subprocess.TimeoutExpired) as exc:
        cli.fail("agent.mcp.serve", type(exc).__name__)

    definition = cli.home / "definition.json"
    definition.write_text(json.dumps({"description": "fixture",
                                      "dataScope": {"dataReferences": [{"project": PROJECT, "schema": "default", "table": "demo"}]}}))
    namespace = ("--namespace", "123456")
    name = "fixture_spec"
    cli.call("semantic.package.create", name, "--file", definition, "--yes", "--allow-write", *namespace)
    cli.call("semantic.package.list", *namespace)
    ram_package_commands(cli)
    cli.call("semantic.package.get", name, *namespace)
    exported = cli.home / "semantic.json"
    cli.call("semantic.package.export", name, "--output", exported, *namespace)
    if exported.is_file():
        document = json.loads(exported.read_text(encoding="utf-8"))
        document["content"]["semanticModel"] = {"logicalTables": [], "namedFilters": [], "approvedRelationships": []}
        document["content"]["glossary"] = [{"term": "fixture", "definition": "release check"}]
        exported.write_text(json.dumps(document), encoding="utf-8")
    else:
        exported.write_text("{}", encoding="utf-8")
    plan = cli.call("semantic.package.diff", name, "--file", exported, *namespace)
    applied = cli.call("semantic.package.apply", name, "--file", exported, "--plan-digest", plan.get("planDigest", "0" * 64),
                       "--yes", "--allow-write", *namespace)
    cli.call("semantic.package.publish", name, "--expected-spec-id", "fixture_spec",
             "--expected-revision", applied.get("revisionId") or "fixture_missing_revision", "--yes", "--allow-write", *namespace)
    cli.call("semantic.package.revisions", name, *namespace)
    context = cli.call("semantic.context.search", "--name", name, "--max-packages", "1", *namespace,
                       keys=("publishedContexts",))
    cli.expect("semantic.context.search", bool(context.get("publishedContexts")), "Published fixture context is missing")
    scan = cli.call("semantic.suggestions.generate", name, "--selection", "use-existing",
                    "--data-scan-name", "fixture_scan", "--expected-spec-id", "fixture_spec",
                    "--yes", "--allow-write", *namespace, statuses=("success", "pending"))
    cli.expect("semantic.suggestions.generate", scan.get("jobId") == "fixture_scan_job", "Wrong DataScan receipt")
    status = cli.call("semantic.suggestions.status", "fixture_scan", "--job-id", "fixture_scan_job", *namespace)
    cli.expect("semantic.suggestions.status", (status.get("job") or {}).get("status") == "SUCCEEDED",
               "Exact DataScan job was not returned")
    changes = cli.call("semantic.suggestions.apply", name, "--expected-spec-id", "fixture_spec",
                       "--expected-draft-revision", applied.get("revisionId") or "fixture_missing_revision",
                       "--expected-suggestions-revision", "suggested_1", "--sections", "glossary",
                       "--yes", "--allow-write", *namespace)
    cli.expect("semantic.suggestions.apply", changes.get("applied") is True, "Suggestions draft readback was not verified")
    cli.call("semantic.package.delete", name, "--expected-spec-id", "fixture_spec", "--yes", "--allow-write", *namespace)


def native_commands(cli, fe_traffic):
    project = ("--project", PROJECT)
    role = ("fixture", *project)
    account = ("--principal", "ALIYUN$fixture")
    table = ("--object-name", "events")
    cli.call("permission.grants.list", *project, keys=("grants",))
    table_request = cli.home / "table-grants.json"
    table_request.write_text(json.dumps({"project": PROJECT, "table": "events"}), encoding="utf-8")
    cli.call("permission.table.grants", "--file", table_request, keys=("grants",))
    cli.call("permission.role.members.list", *role)
    cli.call("permission.role.acl.get", *role, *table)
    cli.call("permission.role.members.add", *role, *account, "--allow-write")
    cli.call("permission.role.members.remove", *role, *account, "--allow-write")
    cli.call("permission.role.acl.grant", *role, *table, "--privilege", "select", "--allow-write")
    cli.call("permission.role.acl.revoke", *role, *table, "--privilege", "select", "--allow-write")
    security = "ADD TABLE fixture_orders TO PACKAGE fixture_share"
    receipt = ("POST", f"/projects/{PROJECT}/authorization", security)
    before = fe_traffic.count(receipt)
    denied = cli.process("permission.execute", ["permission", "execute", *project, "--command", security, "--json"])
    cli.expect("permission.execute", denied.returncode == 2 and "WRITE_OPT_IN_REQUIRED" in denied.stdout
               and fe_traffic.count(receipt) == before, "Missing write opt-in did not stop the security command")
    cli.call("permission.execute", *project, "--command", security + ";", "--allow-write", keys=("result",))
    cli.expect("permission.execute", fe_traffic.count(receipt) == before + 1,
               "The original Package command must reach the exact project authorization API once")
    cli.call("permission.package.get", *role)
    cli.call("permission.package.add-object", *role, *table, "--object-type", "table",
             "--privilege", "select", "--allow-write")
    cli.call("permission.package.remove-object", *role, *table, "--object-type", "table", "--allow-write")
    cli.call("catalog.partition.get", "events", "--partition", "ds=20260915", keys=("partition",))
    project_data = cli.call("project.get", *project, keys=("description",))
    cli.expect("project.get", project_data.get("description") == "Release fixture", "Wrong ODPS project description")
    quota_help = cli.process("quota.plan.effective", ["quota", "plan", "effective", "--help"])
    cli.expect("quota.plan.effective", quota_help.returncode == 0 and "--stdin" in quota_help.stdout,
               "The effective Quota plan read is missing from help")
    cli.call("quota.list", keys=("quotas",))
    quota = cli.call("quota.get", "--name", "analytics", keys=("basic",))
    cli.expect("quota.get", (quota.get("basic") or {}).get("region") == "cn-shanghai", "Quota region was not verified")


def compare_manifest(cli, baseline, manifest):
    """Compare two consumer entry points before running the mutating fixtures."""
    previous = Commands(baseline, cli.home, cli.config, cli.env["SSL_CERT_FILE"])
    reference = previous.call("agent.manifest", keys=("commands", "command_count"))
    if previous.failures:
        cli.fail("agent.manifest", "The baseline manifest could not be collected")
        return False
    if manifest == reference:
        return True
    candidate_commands = {item["command"]: item for item in manifest.get("commands", [])}
    reference_commands = {item["command"]: item for item in reference.get("commands", [])}
    changed = sorted(name for name in candidate_commands.keys() | reference_commands.keys()
                     if candidate_commands.get(name) != reference_commands.get(name))
    metadata = sorted(key for key in manifest.keys() | reference.keys()
                      if key != "commands" and manifest.get(key) != reference.get(key))
    cli.fail("agent.manifest", f"Contract differs from baseline; commands: {changed}; manifest keys: {metadata}")
    return False


def legacy_commands(cli, job_id):
    sql = "SELECT 7 AS e2e_value"
    for current, legacy, arguments, command, field, stdin in (
        ("query.run", "query", [sql], "query", "rows", None),
        ("query.run", "query", ["--stdin"], "query", "rows", sql),
        ("query.run", "query", ["--", sql], "query", "rows", None),
        ("query.cost", "query", [sql, "--mode", "cost"], "query cost", "analysis", None),
        ("query.explain", "query", ["--mode=explain", "--stdin"], "query explain", "analysis", sql),
        ("query.cost", "query", ["--project", PROJECT, "cost", sql], "query cost", "analysis", None),
        ("query.explain", "query", ["--project", PROJECT, "explain", sql], "query explain", "analysis", None),
        ("catalog.table.describe", "meta describe", ["demo"], "meta describe", "table", None),
        ("catalog.table.freshness", "meta freshness", ["events"], "meta freshness", "freshness", None),
        ("catalog.partition.latest", "meta latest-partition", ["events"], "meta latest-partition", "partition", None),
        ("catalog.partition.list", "meta partitions", ["events"], "meta partitions", "partitions", None),
        ("catalog.schema.list", "meta list-schemas", [], "meta list-schemas", "schemas", None),
        ("catalog.schema.list", "meta list-schemas", ["--project", SCHEMA_PROJECT], "meta list-schemas", "schemas", None),
        ("catalog.table.list", "meta list-tables", ["--limit", "1"], "meta list-tables", "tables", None),
        ("catalog.table.search", "meta search", ["demo", "--limit", "1"], "meta search", "search", None),
        ("catalog.column.search", "meta search-columns", ["id"], "meta search-columns", "search", None),
        ("permission.can-i", "auth can-i", ["--table", "demo", "--operation", "Select"],
         "auth can-i", "authorization", None),
        ("job.task.detail", "job task-detail", [job_id], "job task-detail", "detail", None),
        ("job.task.summary", "job task-summary", [job_id], "job task-summary", "summary", None),
        ("query.submit", "job submit", ["--stdin"], "job submit", "job_id", sql),
    ):
        result = cli.process(current, [*legacy.split(), "--json", *arguments], input_text=stdin)
        try:
            payload = json.loads(result.stdout)
        except ValueError:
            cli.fail(current, f"Legacy invocation {legacy} did not return a JSON envelope")
            continue
        data = payload.get("data") or {}
        statuses = ("success", "pending") if current == "query.submit" else ("success",)
        cli.expect(current, result.returncode == 0 and payload.get("status") in statuses,
                   f"Legacy invocation {legacy} failed")
        cli.expect(current, payload.get("command") == command, f"Legacy envelope command changed for {command}")
        if field == "schemas":
            model, expected = ("3-tier", [{"name": "default"}]) if arguments else ("2-tier", [])
            cli.expect(current, data.get("namespace_model") == model and data.get("schemas") == expected,
                       f"Incorrect legacy schema listing for {model} project")
        elif field == "rows":
            cli.expect(current, (data.get("result") or {}).get("rows") == [{"e2e_value": 7}],
                       "Legacy query did not return the expected row")
        else:
            cli.expect(current, bool(data.get(field)), f"Missing {field} from legacy invocation {legacy}")


def acceptance(executable, root, upstream, expected_version, baseline=None):
    home = root / "home"
    home.mkdir()
    (home / ".maxc").mkdir()
    (home / ".maxc" / "config.yaml").write_text("telemetry:\n  enabled: false\n", encoding="utf-8")
    with ExitStack() as stack:
        endpoint, mcp_endpoint, cert, traffic, fe_traffic = stack.enter_context(fixtures(root, upstream))
        proxy, pop_traffic = stack.enter_context(pop_proxy(root, cert))
        # The public client uses dummy signing credentials and loopback endpoints.
        config = root / "fixture.yaml"
        options = {
            "telemetry": {"enabled": False},
            "default_schema": "default",
            "auth": {
                "provider": "access_key", "access_id": "fixture", "secret_access_key": "fixture",
                "project": PROJECT, "region_name": "cn-shanghai", "endpoint": endpoint, "catalog_endpoint": endpoint,
                "tunnel_endpoint": upstream.geturl(),
            },
            "mcp": {"enabled": True, "endpoint": mcp_endpoint, "timeout_seconds": 4},
        }
        config.write_text(json.dumps(options), encoding="utf-8")
        # The emulator serves Tunnel downloads, while the loopback proxy
        # also serves the bounded preview protocol.
        options["auth"]["tunnel_endpoint"] = endpoint
        (home / "preview.yaml").write_text(json.dumps(options), encoding="utf-8")
        cli = Commands(executable, home, config, cert)
        manifest = cli.call("agent.manifest", keys=("cli_version", "commands", "command_count"))
        advertised = {item["command"] for item in manifest.get("commands", [])}
        require(advertised and len(advertised) == manifest["command_count"], "Invalid command inventory")
        if expected_version is not None:
            cli.expect("agent.manifest", manifest["cli_version"] == expected_version,
                       f"Expected candidate {expected_version}, got {manifest['cli_version']}")
        manifest_matches = compare_manifest(cli, baseline, manifest) if baseline else None
        local_commands(cli, endpoint)
        local_business_commands(cli)
        function_preflight(cli, traffic)
        data_commands(cli)
        job_id = job_commands(cli)
        legacy_commands(cli, job_id)
        remote_commands(cli)
        native_commands(cli, fe_traffic)
        control_plane_commands(cli, proxy, pop_traffic, fe_traffic)
        missing = advertised - cli.attempted
        unexpected = cli.attempted - advertised
        summary = {
            "version": manifest["cli_version"],
            "advertised": len(advertised),
            "attempted": len(cli.attempted),
            "passed": len(advertised & cli.attempted - set(cli.failures)),
            "commands": sorted(cli.attempted),
            "failed": sorted(cli.failures),
            "missing": sorted(missing),
            "unexpected": sorted(unexpected),
        }
        if manifest_matches is not None:
            summary["baseline_manifest_matches"] = manifest_matches
        print(json.dumps(summary), flush=True)
        if cli.failures or missing or unexpected:
            (root / "fixture-fe-requests.json").write_text(json.dumps(fe_traffic), encoding="utf-8")
            (root / "fixture-requests.json").write_text(json.dumps(traffic), encoding="utf-8")
            return 1
        return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--maxc", type=Path, required=True, help="Installed MaxC console script or built executable")
    parser.add_argument("--baseline-maxc", type=Path, help="Compare the complete manifest to an installed baseline executable")
    parser.add_argument("--expected-version", help="Version that the release candidate must report")
    parser.add_argument("--emulator", help="Use an isolated, seeded emulator on 127.0.0.1 instead of starting Docker")
    parser.add_argument("--work-dir", type=Path, help="Retain this run's synthetic state in a new directory")
    args = parser.parse_args()
    executable = args.maxc.resolve()
    require(executable.is_file(), "--maxc must point to the candidate executable")
    baseline = args.baseline_maxc.resolve() if args.baseline_maxc else None
    if baseline:
        require(baseline.is_file(), "--baseline-maxc must point to the reference executable")
    if args.emulator:
        endpoint = urlsplit(args.emulator)
        require(endpoint.scheme == "http" and endpoint.hostname == "127.0.0.1" and endpoint.port, "--emulator must be a loopback HTTP address")
    with tempfile.TemporaryDirectory(prefix="maxc-release-commands-") as temp:
        root = args.work_dir.resolve() if args.work_dir else Path(temp).resolve()
        if args.work_dir:
            root.mkdir(mode=0o700)
        if args.emulator:
            return acceptance(executable, root, endpoint, args.expected_version, baseline)
        with emulator() as endpoint:
            return acceptance(executable, root, endpoint, args.expected_version, baseline)


if __name__ == "__main__":
    sys.exit(main())
