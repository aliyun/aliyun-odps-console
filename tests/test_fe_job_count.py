"""Exercise the public command against FE pages, without POP or a default project."""

import json
import os
import subprocess
import sys
from collections import Counter
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest

from scripts.release_e2e.services import WireHandler, server

pytestmark = pytest.mark.unit


def instance(name, status="Terminated", when="10:00:00"):
    return (f"<Instance><Name>{name}</Name><StartTime>Wed, 23 Dec 2026 {when} GMT</StartTime>"
            f"<Status>{status}</Status></Instance>")


@pytest.mark.parametrize("scope", ["account", "project", "denied"])
def test_fe_count_cli(tmp_path, scope):
    calls = Counter()

    class Handler(WireHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            calls[url.path] += 1
            if url.path.endswith("/instances"):
                assert parse_qs(url.query)["onlyowner"] == ["no"]
            params = parse_qs(url.query)
            if url.path == "/api/projects":
                if "marker" in params:
                    return self.xml("<Projects><Project><Name>two</Name></Project></Projects>")
                return self.xml("<Projects><Marker>m</Marker><Project><Name>one</Name></Project></Projects>")
            if url.path == "/api/projects/one/instances":
                if "marker" in params:
                    return self.xml("<Instances>" + instance("x") + instance("excluded", when="11:00:00")
                                    + instance("z") + "</Instances>")
                return self.xml("<Instances><Marker>n</Marker>" + instance("x") + "</Instances>")
            if url.path == "/api/projects/two/instances":
                if scope == "denied":
                    return self.respond({"Code": "NoPermission"}, status=403)
                return self.xml("<Instances>" + instance("x") + instance("w") + instance("v") + "</Instances>")
            if "taskstatus" in url.query:
                state = "Failed" if "/two/" in url.path else "Success"
                return self.xml(f"<Instance><Tasks><Task Type='SQLCost'><Name>cost</Name><Status>{state}</Status>"
                                "</Task></Tasks></Instance>")
            return self.respond({"Code": "NoSuchObject"}, status=404)

    config = tmp_path / "maxc.json"
    with server(Handler) as endpoint:
        config.write_text(json.dumps({
            "mode": "internal", "default_region": "cn-shanghai", "state_dir": str(tmp_path / "state"),
            "auth": {"provider": "access_key", "access_id": "fixture-id", "secret_access_key": "fixture-secret",
                     "endpoint": f"{endpoint}/api"},
        }))
        env = {k: v for k, v in os.environ.items() if not k.startswith(("ALIBABA", "MAXCOMPUTE", "ODPS", "MAXC_"))}
        env.update(PYTHONPATH=str(Path(__file__).resolve().parents[1] / "src"), NO_PROXY="127.0.0.1")
        target = ["--project", "one"] if scope == "project" else ["--scope", "principal"]
        result = subprocess.run(
            [sys.executable, "-m", "maxc_cli", "--config", str(config), "job", "count", *target,
             "--start", "2026-12-23T10:00:00Z", "--end", "2026-12-23T11:00:00Z", "--json"],
            cwd=tmp_path, env=env, text=True, capture_output=True, timeout=20)
        assert result.returncode == 0, (result.stdout, result.stderr)
        data = json.loads(result.stdout)["data"]
    assert calls["/api/projects"] == (0 if scope == "project" else 2)
    assert calls["/api/projects/one/instances/x"] == 1
    assert calls["/api/projects/two/instances"] == (0 if scope == "project" else 1)
    assert not any("jobs/count" in path or "excluded" in path for path in calls)
    assert data["coverage"]["complete"] == (scope != "denied")
    assert data["outcomes"]["success"] == 2
    if scope == "denied":
        assert data["rates"] is None and data["coverage"]["issues"]
        assert data["counts"]["failed"] is None
    elif scope == "project":
        assert data["rates"]["success"] == 1
    else:
        assert data["rates"] == {"success": 0.4, "failure": 0.6, "denominator": 5}
        assert data["counts"] == {"terminated": 2, "failed": 3, "cancelled": 0}
        assert len(data["failedExamples"]) == 3


def scan(monkeypatch, reader, **limits):
    from maxc_cli.workflows import job_inspection as scan_module

    monkeypatch.setattr(scan_module, "InspectionReader", lambda *_: reader)
    for key, value in limits.items():
        monkeypatch.setattr(scan_module, key, value)
    return scan_module.inspect_jobs(None, "cn-test", None, {}, 0, 10, ["failed", "submitted"])


class ManyProjects:
    def __init__(self):
        self.calls = []

    def projects(self, *_):
        return ["p1", "p2", "p3"], None

    def instances(self, project, *args):
        return [(str(i), "terminated") for i in range(12)] + [("a", "running"), ("b", "failed")], None

    def outcome(self, project, iid):
        self.calls.append((project, iid))
        return "cancelled"


def test_small_detail_budget_is_shared_and_failure_briefs_survive(monkeypatch):
    reader = ManyProjects()
    result = scan(monkeypatch, reader, MAX_TASK_READS=3)
    assert sorted(reader.calls) == [("p1", "0"), ("p2", "0"), ("p3", "0")]
    assert result["outcomes"] == {
        "success": 0, "failed": 3, "cancelled": 3, "running": 3, "suspended": 0, "unknown": 33}
    assert result["coverage"]["issues"] == {"taskLimit": 1}
    assert result["counts"] == {"failed": None, "submitted": None}
    assert result["rates"] is None


@pytest.mark.parametrize("limit,value,issue", [("MAX_PROJECTS", 2, "projectLimit"), ("MAX_INSTANCES", 3, "instanceLimit"),
                                                ("MAX_PAGES", 2, "pageLimit")])
def test_ceiling_never_returns_an_exact_count(monkeypatch, limit, value, issue):
    result = scan(monkeypatch, ManyProjects(), **{limit: value})
    assert not result["coverage"]["complete"]
    assert result["coverage"]["issues"][issue] == 1
    assert result["coverage"]["pages"] <= (value if limit == "MAX_PAGES" else 4)
    assert result["counts"]["failed"] is None and result["rates"] is None


def test_empty_projects_and_stuck_cursor(monkeypatch):
    reader = ManyProjects()
    reader.instances = lambda *_: ([("one", "running")], "loop")
    result = scan(monkeypatch, reader)
    assert result["coverage"]["issues"] == {"repeatedMarker": 3}
    assert result["rates"] is None
    reader.instances = lambda *_: ([], None)
    result = scan(monkeypatch, reader)
    assert result["counts"] == {"failed": 0, "submitted": None}
    assert result["rates"] is None and not reader.calls


def test_failed_detail_is_not_counted_as_success(monkeypatch):
    from maxc_cli.exceptions import PermissionDeniedError

    reader = ManyProjects()
    reader.instances = lambda *_: ([("sample", "terminated")], None)

    def denied(*_):
        raise PermissionDeniedError("denied")

    reader.outcome = denied
    result = scan(monkeypatch, reader)
    assert result["outcomes"]["unknown"] == 3 and result["outcomes"]["success"] == 0
    assert result["rates"] is None and not result["coverage"]["complete"]


def test_concurrency_is_bounded_even_for_a_large_account(monkeypatch):
    import threading
    import time

    class Large(ManyProjects):
        active = peak = 0
        lock = threading.Lock()

        def projects(self, *_):
            return [f"p{i}" for i in range(480)], None

        def instances(self, *_):
            with self.lock:
                self.active += 1
                self.peak = max(self.active, self.peak)
            time.sleep(0.002)
            with self.lock:
                self.active -= 1
            return [], None

    reader = Large()
    result = scan(monkeypatch, reader, WORKERS=4)
    assert result["coverage"]["projectsListed"] == 480
    assert 1 < reader.peak <= 4
    assert not reader.calls


def test_no_usable_project_does_not_become_a_zero(monkeypatch):
    from maxc_cli.exceptions import BackendConnectionError
    with pytest.raises(BackendConnectionError):
        scan(monkeypatch, ManyProjects(), SCAN_SECONDS=0)


def test_running_only_skips_task_detail_and_never_emits_rates(monkeypatch):
    from maxc_cli.workflows import job_inspection
    reader = ManyProjects()
    monkeypatch.setattr(job_inspection, "InspectionReader", lambda *_: reader)
    result = job_inspection.inspect_jobs(None, "cn-test", None, {}, 0, 10, ["running"])
    assert result["counts"] == {"running": 3} and not reader.calls
    assert result["rates"] is None and result["outcomes"] is None


def test_brief_proves_a_failure_but_never_multitask_success():
    from types import SimpleNamespace

    from maxc_cli.backends.fe.inspection import InspectionReader

    rows = "".join(instance(k).replace("</Instance>", f"<TaskStatus>{state}</TaskStatus></Instance>")
                   for k, state in (("a", "Failed"), ("b", "Success"), ("c", "Cancelled")))
    rest = SimpleNamespace(get=lambda *args, **kw: SimpleNamespace(content=f"<Instances>{rows}</Instances>"))
    client = SimpleNamespace(rest=rest, projects=SimpleNamespace(resource=lambda: "/projects"))
    reader = InspectionReader(client, float("inf"))
    assert reader.instances("p", 0, 2000000000, None)[0] == [
        ("a", "failed"), ("b", "terminated"), ("c", "terminated")]


def test_in_flight_and_cancellation_do_not_inflate_the_denominator(monkeypatch):
    reader = ManyProjects()
    reader.instances = lambda p, *_: ([(p, "terminated")], None)
    reader.outcome = lambda p, _: {"p1": "terminated", "p2": "failed", "p3": "cancelled"}[p]
    result = scan(monkeypatch, reader)
    assert result["rates"] == {"success": 0.5, "failure": 0.5, "denominator": 2}
    assert result["counts"] == {"failed": 1, "submitted": None}
    reader.instances = lambda p, *_: ([(p, "terminated" if p != "p3" else "running")], None)
    assert scan(monkeypatch, reader)["rates"] is None
