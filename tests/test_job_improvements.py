"""Tests for job command improvements."""

import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from email.utils import format_datetime
from io import StringIO
from pathlib import Path
from unittest.mock import MagicMock, patch
from urllib.parse import parse_qs, urlsplit

import pytest

pytestmark = pytest.mark.unit

from maxc_cli.app import MaxCApp
from maxc_cli.cli import run
from maxc_cli.exceptions import BackendConnectionError, ValidationError
from scripts.release_e2e.services import WireHandler, server

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def make_app(tmp_path: Path) -> MaxCApp:
    """Return a MaxCApp with a per-test job store and pagination cache."""
    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        "default_project: test_project\nstate_dir: state\ncache_dir: cache\n",
        encoding="utf-8",
    )
    app = MaxCApp(cwd=tmp_path, config_path=config_path, load_backend=False)
    app.remote_jobs = False
    return app


def run_cmd(tmp_path: Path, argv: list[str]) -> tuple[int, dict, str]:
    config_path = tmp_path / "config.yaml"
    config_path.write_text("default_project: test_project\n", encoding="utf-8")
    stdout = StringIO()
    stderr = StringIO()
    env_keys = [k for k in os.environ if "ODPS" in k or "MAXCOMPUTE" in k or "ALIBABA" in k]
    with patch.dict(os.environ, {k: "" for k in env_keys}, clear=False):
        code = run(["--config", str(config_path), *argv], cwd=tmp_path, stdout=stdout, stderr=stderr)
    raw = stdout.getvalue()
    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        data = {}
    return code, data, stderr.getvalue()


@pytest.mark.parametrize("days", [1, 8])
def test_windowed_job_list_reads_fe_and_continues_within_the_same_window(tmp_path, days):
    start = 1796634000
    end = start + days * 86400
    calls = []

    def instance(job_id, timestamp):
        stamp = format_datetime(datetime.fromtimestamp(timestamp, tz=timezone.utc), usegmt=True)
        return (
            f"<Instance><Name>{job_id}</Name><StartTime>{stamp}</StartTime>"
            "<Status>Running</Status><Owner>fixture-user</Owner></Instance>"
        )

    class Instances(WireHandler):
        def do_GET(self):
            request = urlsplit(self.path)
            params = parse_qs(request.query)
            calls.append((request.path, params))
            if request.path != "/api/projects/bird/instances":
                self.respond({"Code": "NoSuchObject"}, status=404)
                return
            if params.get("marker"):
                rows = instance("job-c", end - 1) + instance("at-end", end)
                self.xml(f"<Instances>{rows}</Instances>")
            else:
                rows = instance("before", start - 1) + instance("job-a", start) + instance("job-b", end - 1)
                self.xml(f"<Instances><Marker>next</Marker>{rows}</Instances>")

    project_root = Path(__file__).resolve().parents[1]
    config_path = tmp_path / "maxc.json"
    with server(Instances) as endpoint:
        config_path.write_text(json.dumps({
            "mode": "internal",
            "default_region": "cn-shanghai",
            "state_dir": str(tmp_path / "state"),
            "auth": {
                "provider": "access_key", "access_id": "fixture-id", "secret_access_key": "fixture-secret",
                "endpoint": f"{endpoint}/api",
            },
        }), encoding="utf-8")
        env = {
            **{key: value for key, value in os.environ.items()
               if not key.startswith(("ALIBABA", "ODPS", "MAXCOMPUTE", "MAXC_"))},
            "PYTHONPATH": str(project_root / "src"), "NO_PROXY": "127.0.0.1",
            "MAXCOMPUTE_OPENAPI_ENDPOINT": urlsplit(endpoint).netloc,
        }
        argv = [sys.executable, "-m", "maxc_cli", "--config", str(config_path), "job", "list"]
        window = [datetime.fromtimestamp(value, tz=timezone.utc).isoformat() for value in (start, end)]
        args = ["--project", "bird", "--start", window[0], "--end", window[1], "--limit", "2", "--json"]

        def invoke(*extra, payload=None, expected_exit=0):
            result = subprocess.run(
                [*argv, *extra], cwd=tmp_path, env=env, capture_output=True, text=True, timeout=15,
                input=json.dumps(payload) if payload is not None else None,
            )
            assert result.returncode == expected_exit, (result.stdout, result.stderr)
            return json.loads(result.stdout)

        first = invoke(*args)["data"]
        assert first["provenance"]["provider"] == "MaxCompute FE"
        assert first["windowTimeField"] == "instance.start_time"
        assert [row["jobRef"]["instanceId"] for row in first["runs"]] == ["job-c", "job-b"]
        assert first["total"] == 3
        continuation = {
            "project": "bird", "window": {"start": window[0], "end": window[1]},
            "page": {"limit": 2, "cursor": first["nextCursor"]},
        }
        second = invoke("--stdin", "--json", payload=continuation)["data"]
        assert [row["jobRef"]["instanceId"] for row in second["runs"]] == ["job-a"]
        assert second["total"] == 3
        assert second["nextCursor"] is None
        if days == 1:
            rejected = invoke("--stdin", "--json", payload={
                **continuation, "filters": {"status": "running"},
            }, expected_exit=1)
            assert rejected["error"]["code"] == "VALIDATION_ERROR"
            filtered = invoke(*args, "--status", "running", "--instance-id", "job-b")["data"]
            assert [row["jobRef"]["instanceId"] for row in filtered["runs"]] == ["job-b"]
            assert filtered["coverage"]["complete"] is True

    listings = [params for path, params in calls if path == "/api/projects/bird/instances"]
    assert len(listings) == (6 if days == 1 else 4)
    assert all(params["daterange"] == [f"{start}:{end}"] for params in listings)
    if days == 1:
        assert all(params["status"] == ["Running"] for params in listings[-2:])
    assert all(path in {"/api/logview/host", "/api/projects/bird/instances"} for path, _ in calls)


# ---------------------------------------------------------------------------
# Task 1: Polling error handling
# ---------------------------------------------------------------------------

class FakeInstance:
    """Fake ODPS instance for testing wait_job polling."""

    def __init__(self, *, reload_errors: int = 0, final_status: str = "TERMINATED") -> None:
        self._reload_errors = reload_errors
        self._reload_calls = 0
        self.status = type("Status", (), {"__str__": lambda s: "Instance.RUNNING"})()
        self.start_time = None
        self.end_time = None
        self.tasks = []
        self._final_status_str = final_status

    def reload(self, blocking: bool = False) -> None:
        self._reload_calls += 1
        if self._reload_calls <= self._reload_errors:
            raise OSError(f"network error #{self._reload_calls}")
        # Set terminal status
        self.status = type("Status", (), {"__str__": lambda s: self._final_status_str})()

    def is_successful(self) -> bool:
        return True

    def get_task_statuses(self) -> list:
        return []

    def get_logview_address(self, *a, **kw) -> str:
        return ""


def make_job_mixin_with_instance(instance: FakeInstance):
    """Return a JobMixin-like object whose _get_instance returns the given instance."""
    from maxc_cli.backends.fe.job import JobMixin

    class _TestBackend(JobMixin):
        project = "test_project"
        odps = None

        def _get_instance(self, job_id, *, project=None, session_context=None):
            return instance

        def _instance_to_job_info(self, inst, *, project=None):
            from maxc_cli.models import JobInfo
            status_str = str(getattr(inst, "status", "")).split(".")[-1]
            return JobInfo(
                job_id="job_test",
                status="success" if status_str != "RUNNING" else "running",
                progress=100,
                project=project or "test_project",
            )

    return _TestBackend()


def test_safe_logview_removes_signed_query_fragment_and_userinfo():
    from maxc_cli.backends.fe.job import JobMixin

    instance = MagicMock()
    instance.get_logview_address.return_value = (
        "https://token:secret@logview.example.test/jobs/job-1"
        "?token=sensitive&expires=123#signed-fragment"
    )

    assert JobMixin._safe_logview(object(), instance) == (
        "https://logview.example.test/jobs/job-1"
    )


def test_safe_logview_keeps_numeric_mcqa_subquery_but_removes_signature():
    from maxc_cli.backends.fe.job import JobMixin

    instance = MagicMock()
    instance.get_logview_address.return_value = (
        "https://logview.example.test/jobs/job-1"
        "?subQuery=7&token=sensitive&expires=123#fragment"
    )

    assert JobMixin._safe_logview(object(), instance) == (
        "https://logview.example.test/jobs/job-1?subQuery=7"
    )


def test_safe_logview_fail_closes_for_malformed_authority_with_userinfo():
    from maxc_cli.backends.fe.job import JobMixin

    instance = MagicMock()
    instance.get_logview_address.return_value = (
        "https://user:secret@[bad/path?token=sensitive#fragment"
    )

    sanitized = JobMixin._safe_logview(object(), instance)
    assert sanitized == "[redacted invalid LogView URL]"
    assert "user" not in sanitized
    assert "secret" not in sanitized
    assert "token" not in sanitized


@pytest.mark.parametrize(
    "unsafe_url",
    [
        "https:user:secret@example.com/job?token=sensitive",
        "user:secret@host/path?subQuery=1&token=sensitive",
        "javascript:alert(1)?token=sensitive",
        "file:///tmp/secret?token=sensitive",
        "https://logview.example.test/job\nX-Token: secret",
        "https://logview.example.test:secret-token/job?token=sensitive",
        "https://logview.example.test:99999/job?token=sensitive",
        "https://log view.example.test/job?token=sensitive",
        "https://-logview.example.test/job?token=sensitive",
    ],
)
def test_safe_logview_fail_closes_for_non_http_or_structurally_invalid_url(
    unsafe_url,
):
    from maxc_cli.backends.fe.job import JobMixin

    instance = MagicMock()
    instance.get_logview_address.return_value = unsafe_url

    sanitized = JobMixin._safe_logview(object(), instance)
    assert sanitized == "[redacted invalid LogView URL]"
    assert "secret" not in sanitized
    assert "token" not in sanitized


def test_safe_logview_preserves_valid_explicit_port():
    from maxc_cli.backends.fe.job import JobMixin

    instance = MagicMock()
    instance.get_logview_address.return_value = (
        "https://logview.example.test:8443/job?token=sensitive"
    )

    assert JobMixin._safe_logview(object(), instance) == (
        "https://logview.example.test:8443/job"
    )


def test_logview_output_keeps_legacy_access_and_job_insights_routing():
    from maxc_cli.backends.fe.job import JobMixin
    from maxc_cli.models import Envelope

    for url in (
        "http://logview.odps.aliyun.com/logview/"
        "?h=https://service.example.test/api&p=test_proj&i=job-1&token=fixture-access&subQuery=7",
        "https://maxcompute.console.aliyun.com/cn-hangzhou/job-insights"
        "?h=https://service.example.test/api&p=test_proj&i=job-1&subQuery=7",
    ):
        instance = MagicMock()
        instance.get_logview_address.return_value = url
        address = JobMixin._safe_logview(object(), instance)
        assert address == url
        assert Envelope(command="job.status", status="success", metadata={"logview": address}).to_dict()["metadata"]["logview"] == url


def test_logview_output_drops_unrelated_secrets_and_default_still_redacts_token():
    from maxc_cli.contracts.logview import sanitize_logview_url
    from maxc_cli.models import Envelope

    routing = "h=https://service.example.test/api&p=test_proj&i=job-1"
    url = f"https://logview.example.test/logview/?{routing}&token=fixture-access&secret=other-secret#fragment"
    payload = Envelope(command="query", status="success", metadata={"logview": url}).to_dict()
    assert payload["metadata"]["logview"].endswith("&token=fixture-access")
    assert "other-secret" not in payload["metadata"]["logview"]
    assert "fragment" not in payload["metadata"]["logview"]
    assert "fixture-access" not in sanitize_logview_url(url)


@pytest.mark.parametrize("routing", [
    "h=https://service.example.test/api&p=test_proj",
    "h=https://user:password@service.example.test/api&p=test_proj&i=job-1",
    "h=https://service.example.test/api?secret=hidden&p=test_proj&i=job-1",
])
def test_logview_output_never_preserves_token_without_safe_complete_routing(routing):
    from maxc_cli.contracts.logview import sanitize_logview_url

    url = f"https://logview.example.test/logview/?{routing}&token=fixture-access"
    assert "fixture-access" not in sanitize_logview_url(url, include_access_token=True)


def test_polling_continues_after_fewer_than_5_consecutive_errors() -> None:
    """4 consecutive reload failures should not raise — polling continues."""
    instance = FakeInstance(reload_errors=4)
    backend = make_job_mixin_with_instance(instance)
    result = backend.wait_job("job_test", poll_interval=0)
    assert result.status == "success"
    assert instance._reload_calls == 5  # 4 errors + 1 success


def test_polling_raises_after_5_consecutive_errors() -> None:
    """5 consecutive reload failures should raise BackendConnectionError."""
    instance = FakeInstance(reload_errors=10)  # always fails
    backend = make_job_mixin_with_instance(instance)
    with pytest.raises(BackendConnectionError, match="network error"):
        backend.wait_job("job_test", poll_interval=0)
    assert instance._reload_calls == 5


def test_polling_resets_error_count_on_success() -> None:
    """Error counter resets on a successful reload; a later burst of 4 errors is fine."""

    class IntermittentInstance(FakeInstance):
        def reload(self, blocking=False):
            self._reload_calls += 1
            # Fail calls 1–4 (4 errors), succeed call 5 (still RUNNING),
            # fail calls 6–9 (4 errors), succeed call 10 (terminal)
            if self._reload_calls in (1, 2, 3, 4, 6, 7, 8, 9):
                raise OSError("transient error")
            if self._reload_calls == 5:
                return  # reload succeeds but status remains RUNNING; counter resets, loop continues
            # call 10: terminal
            self.status = type("Status", (), {"__str__": lambda s: "TERMINATED"})()

    instance = IntermittentInstance(reload_errors=0)
    backend = make_job_mixin_with_instance(instance)
    result = backend.wait_job("job_test", poll_interval=0)
    assert result.status == "success"


def test_polling_does_not_treat_suspended_or_unknown_status_as_terminal() -> None:
    """Only a confirmed TERMINATED state may end remote polling."""

    class StatusSequenceInstance(FakeInstance):
        def __init__(self) -> None:
            super().__init__()
            self._statuses = iter(("SUSPENDED", "QUEUED", "RUNNING", "TERMINATED"))

        def reload(self, blocking=False):
            self._reload_calls += 1
            status = next(self._statuses)
            self.status = type("Status", (), {"__str__": lambda s, value=status: value})()

    instance = StatusSequenceInstance()
    backend = make_job_mixin_with_instance(instance)
    result = backend.wait_job("job_test", poll_interval=0)

    assert result.status == "success"
    assert instance._reload_calls == 4


@pytest.mark.parametrize(
    ("task_states", "expected"),
    [(["CANCELLED"], "cancelled"), (["SUCCESS", "CANCELED"], "cancelled"),
     (["FAILED", "CANCELLED"], "failure"), (["UNKNOWN", "CANCELLED"], "failure"),
     (["FAILED"], "failure"), ([], "failure")],
)
def test_terminated_job_uses_explicit_task_cancellation(tmp_path, task_states, expected) -> None:
    from enum import Enum
    from types import SimpleNamespace

    from maxc_cli.backends.fe.job import JobMixin

    state = Enum("TaskStatus", "CANCELLED CANCELED SUCCESS FAILED UNKNOWN")
    instance = SimpleNamespace(
        id="job-test", status="TERMINATED", reload=lambda **_: None,
        get_task_statuses=lambda: {str(i): SimpleNamespace(status=state[value])
                                   for i, value in enumerate(task_states)},
        is_successful=lambda: False,
        get_task_results=lambda: {"task": "Task failed"},
        start_time=None, end_time=None,
    )
    info = JobMixin()._instance_to_job_info(instance, project="test_project")
    envelope = make_app(tmp_path)._job_info_envelope("job.status", info)
    assert info.status == expected
    if expected == "cancelled":
        assert envelope.status == "success"
        assert envelope.data["stage"] == envelope.data["status"] == "cancelled"
        assert envelope.error is None
    else:
        assert envelope.status == "failure"
        assert envelope.error.code == "EXECUTION_FAILED"


@pytest.mark.parametrize("error_name", ["InvalidArgument", "InvalidParameter"])
def test_job_info_rejects_malformed_instance_ids(error_name: str) -> None:
    """PyODPS input errors must not degrade into a successful pending status."""
    from odps import errors as odps_errors

    from maxc_cli.backends.fe.job import JobMixin

    error_type = getattr(odps_errors, error_name)

    class InvalidInstance:
        id = "malformed-job-id"

        def reload(self, blocking=False):
            raise error_type("invalid instance identifier")

    with pytest.raises(ValidationError, match="rejected job ID"):
        JobMixin()._instance_to_job_info(InvalidInstance(), project="test_project")


# ---------------------------------------------------------------------------
# Task 2: job wait --timeout
# ---------------------------------------------------------------------------

def test_job_wait_accepts_timeout_flag(tmp_path: Path) -> None:
    """job wait --timeout N should be accepted by the parser without error."""
    code2, _, stderr = run_cmd(tmp_path, ["job", "wait", "--timeout", "600", "nonexistent_job_id"])
    # Will fail with NotFoundError, NOT an argparse error
    assert "unrecognized arguments" not in stderr
    assert code2 != 0  # job not found is expected


def test_job_wait_timeout_default_is_none(tmp_path: Path) -> None:
    """When --timeout is not supplied, args.timeout must be None."""
    from maxc_cli.cli import build_parser
    parser = build_parser()
    args = parser.parse_args(["job", "wait", "some_job_id"])
    assert args.timeout is None


# ---------------------------------------------------------------------------
# Task 3: job list --limit
# ---------------------------------------------------------------------------

def _seed_jobs(app: MaxCApp, count: int) -> list[str]:
    """Create `count` local jobs and return their IDs."""
    jobs_store = app._ensure_job_store()
    ids = []
    for i in range(count):
        job = jobs_store.create_job(
            sql=f"SELECT {i}",
            project="test_project",
            result={
                "data": {
                    "rows": [{"v": i}],
                    "schema": [{"name": "v", "type": "bigint"}],
                    "total_rows": 1,
                    "returned_rows": 1,
                    "has_more": False,
                    "next_cursor": None,
                },
                "metadata": {"project": "test_project", "elapsed_ms": 1},
                "agent_hints": {"warnings": []},
            },
        )
        ids.append(job["job_id"])
    return ids


def test_job_list_limit_flag_accepted(tmp_path: Path) -> None:
    """--limit flag must parse without error."""
    from maxc_cli.cli import build_parser
    parser = build_parser()
    args = parser.parse_args(["job", "list", "--limit", "5"])
    assert args.limit == 5


def test_job_list_default_limit_is_20(tmp_path: Path) -> None:
    from maxc_cli.cli import build_parser
    parser = build_parser()
    args = parser.parse_args(["job", "list"])
    assert args.limit == 20


def test_job_list_returns_at_most_limit_jobs(tmp_path: Path) -> None:
    """job list with limit=3 returns at most 3 jobs even when 5 exist."""
    app = make_app(tmp_path)
    _seed_jobs(app, 5)

    envelope = app.list_jobs(limit=3)
    assert envelope.status == "success"
    jobs = envelope.data["jobs"]
    assert len(jobs) == 3


# ---------------------------------------------------------------------------
# Task 4: job result --max-rows / --cursor
# ---------------------------------------------------------------------------

def _make_job_with_rows(app: MaxCApp, row_count: int) -> str:
    """Create a local job whose stored result has `row_count` rows."""
    jobs_store = app._ensure_job_store()
    rows = [{"n": i} for i in range(row_count)]
    schema = [{"name": "n", "type": "bigint"}]
    job = jobs_store.create_job(
        sql="SELECT n FROM t",
        project="test_project",
        result={
            "data": {
                "rows": rows,
                "schema": schema,
                "total_rows": row_count,
                "returned_rows": row_count,
                "has_more": False,
                "next_cursor": None,
            },
            "metadata": {"project": "test_project", "elapsed_ms": 10, "sql_executed": "SELECT n FROM t"},
            "agent_hints": {"warnings": []},
        },
    )
    jobs_store.update_job(job["job_id"], status="success", progress=100)
    return job["job_id"]


def test_job_result_max_rows_flag_accepted(tmp_path: Path) -> None:
    from maxc_cli.cli import build_parser
    parser = build_parser()
    args = parser.parse_args(["job", "result", "some_job", "--max-rows", "10"])
    assert args.max_rows == 10


def test_job_result_cursor_flag_accepted(tmp_path: Path) -> None:
    from maxc_cli.cli import build_parser
    parser = build_parser()
    args = parser.parse_args(["job", "result", "some_job", "--cursor", "abc123"])
    assert args.cursor == "abc123"


def test_job_result_default_max_rows_is_100(tmp_path: Path) -> None:
    from maxc_cli.cli import build_parser
    parser = build_parser()
    args = parser.parse_args(["job", "result", "some_job"])
    assert args.max_rows == 100
    assert args.cursor is None


def test_job_result_first_page(tmp_path: Path) -> None:
    """job result with max_rows=3 on a 5-row job returns 3 rows + has_more=True."""
    app = make_app(tmp_path)
    job_id = _make_job_with_rows(app, 5)

    envelope = app.job_result(job_id, max_rows=3)
    assert envelope.status == "success"
    data = envelope.data
    assert len(data["rows"]) == 3
    assert data["rows"] == [{"n": 0}, {"n": 1}, {"n": 2}]
    assert data["has_more"] is True
    assert data["next_cursor"] is not None


def test_job_result_second_page(tmp_path: Path) -> None:
    """Using next_cursor from first page yields the remaining rows."""
    app = make_app(tmp_path)
    job_id = _make_job_with_rows(app, 5)

    first = app.job_result(job_id, max_rows=3)
    cursor = first.data["next_cursor"]

    second = app.job_result(job_id, max_rows=3, cursor=cursor)
    assert second.status == "success"
    assert second.data["rows"] == [{"n": 3}, {"n": 4}]
    assert second.data["has_more"] is False
    assert second.data["next_cursor"] is None


def test_job_result_beyond_end_returns_empty(tmp_path: Path) -> None:
    """Cursor past the end of results returns empty rows, has_more=False."""
    from maxc_cli.contracts.pagination import encode_cursor
    app = make_app(tmp_path)
    job_id = _make_job_with_rows(app, 3)

    session_id = app.cache.create_session(
        job_id=job_id,
        project="test_project",
        sql="SELECT n FROM t",
    )
    cursor = encode_cursor(10, session_id=session_id)  # offset beyond all rows
    envelope = app.job_result(job_id, max_rows=10, cursor=cursor)
    assert envelope.status == "success"
    assert envelope.data["rows"] == []
    assert envelope.data["has_more"] is False


def test_job_result_rejects_missing_local_cursor_context(tmp_path: Path) -> None:
    """A cursor without a saved session must be rejected."""
    from maxc_cli.contracts.pagination import encode_cursor

    app = make_app(tmp_path)
    job_id = _make_job_with_rows(app, 5)

    existing_session_id = app.cache.create_session(job_id=job_id, project="test_project")
    cursor = encode_cursor(2, session_id=existing_session_id + 1)
    with pytest.raises(ValidationError, match="context no longer exists"):
        app.job_result(job_id, max_rows=2, cursor=cursor)


def test_job_result_rejects_cursor_from_another_local_job(tmp_path: Path) -> None:
    app = make_app(tmp_path)
    first_job = _make_job_with_rows(app, 5)
    second_job = _make_job_with_rows(app, 5)

    cursor = app.job_result(first_job, max_rows=2).data["next_cursor"]

    with pytest.raises(ValidationError, match="different job"):
        app.job_result(second_job, max_rows=2, cursor=cursor)


@pytest.mark.parametrize("endpoint", ["https://service.example.test:bad/api", "https://service.example.test:99999/api", "https://service.example.test:0/api", "https://-invalid.example.test/api"])
def test_logview_rejects_invalid_nested_endpoint_authority(endpoint):
    from urllib.parse import urlencode

    from maxc_cli.contracts.logview import sanitize_logview_url

    url = "https://logview.example.test/logview/?" + urlencode({"h": endpoint, "p": "proj", "i": "job-1", "token": "fixture-access"})
    assert "fixture-access" not in sanitize_logview_url(url, include_access_token=True)


def test_remote_list_jobs_reads_newest_across_fe_windows(monkeypatch):
    from datetime import datetime, timezone
    from types import SimpleNamespace

    from maxc_cli.backends.fe import job

    now = 1000
    monkeypatch.setattr(job, "time", lambda: now)

    def item(identifier, timestamp):
        return SimpleNamespace(id=identifier, start_time=datetime.fromtimestamp(timestamp, timezone.utc))

    current = item("current", 999)
    boundary = item("boundary", now + 1 - 60)
    older = item("older", 900)
    oldest = item("oldest", 500)
    windows = []

    def list_instances(*, project, start_time, end_time):
        assert project == "fixture"
        windows.append((start_time, end_time))
        for instance in (oldest, older, boundary, current):
            if start_time <= instance.start_time.timestamp() <= end_time:
                yield instance

    backend = job.JobMixin()
    backend.client = SimpleNamespace(list_instances=list_instances)
    backend._instance_to_job_info = lambda instance, **kwargs: instance
    rows, more = backend.list_jobs(project="fixture", limit=3)
    assert [instance.id for instance in rows] == ["current", "boundary", "older"]
    assert more
    assert windows == [(941, 1001), (401, 941)]
