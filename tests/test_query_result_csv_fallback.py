"""Regression tests for OdpsBackend._instance_to_query_result.

When the pyodps instance tunnel times out, pyodps falls back to a
CsvRecordReader that lacks a `.schema` attribute (its column metadata
is parsed lazily from the CSV header and stored in `_csv_columns`).

The backend used to misread this as "DDL/DML — no schema" and silently
return an empty result, dropping all rows. These tests pin the corrected
behavior.
"""

from __future__ import annotations

import pytest

pytestmark = pytest.mark.unit

from odps.readers import CsvRecordReader

from maxc_cli.backends.fe.job import JobMixin
from maxc_cli.bootstrap import OdpsBackend


class _FakeInstance:
    """Minimal stand-in for an ODPS instance object."""

    id = "fake_instance_id"
    start_time = None
    end_time = None

    def __init__(
        self,
        reader,
        *,
        warn_on_open: str | None = None,
        task_results: dict[str, str] | None = None,
        raise_on_task_results: bool = False,
    ) -> None:
        self._reader = reader
        self._warn_on_open = warn_on_open
        self._task_results = task_results
        self._raise_on_task_results = raise_on_task_results

    def open_reader(self):
        if self._warn_on_open:
            import warnings as _w
            _w.warn(self._warn_on_open, UserWarning, stacklevel=2)
        return self._reader

    def get_task_cost(self):
        return None

    def get_task_results(self):
        if self._raise_on_task_results or self._task_results is None:
            raise RuntimeError("get_task_results not stubbed")
        return dict(self._task_results)


class _StubBackend(JobMixin):
    """Bind just the methods under test without invoking OdpsBackend.__init__."""

    from types import SimpleNamespace

    project = "test_project"
    config = SimpleNamespace(result_read_timeout=300)
    _instance_to_query_result = OdpsBackend._instance_to_query_result
    _task_cost = OdpsBackend._task_cost


def _run(
    reader,
    *,
    sql: str = "SELECT a, b FROM t",
    max_rows: int = 100,
    offset: int = 0,
    warn_on_open: str | None = None,
    task_results: dict[str, str] | None = None,
    raise_on_task_results: bool = False,
):
    instance = _FakeInstance(
        reader,
        warn_on_open=warn_on_open,
        task_results=task_results,
        raise_on_task_results=raise_on_task_results,
    )
    return _StubBackend()._instance_to_query_result(
        instance,
        project="test_project",
        max_rows=max_rows,
        sql=sql,
        elapsed_ms=0,
        offset=offset,
    )


@pytest.mark.parametrize("failure", ["tls", "timeout", "permission", "stream_timeout", "stream_disconnect"])
@pytest.mark.parametrize("result_read_timeout", [300, 600])
def test_query_transport_failure_is_not_successful_raw_output(tmp_path, monkeypatch, failure, result_read_timeout):
    import requests
    from odps import ODPS, options
    from odps.errors import NoPermission
    from odps.models import Instance

    from maxc_cli.config import AuthConfig, load_config
    from maxc_cli.exceptions import MaxCError
    from tests.test_cli_mock import clear_odps_env, isolate_home

    clear_odps_env(monkeypatch)
    isolate_home(monkeypatch, tmp_path)
    config = load_config(tmp_path)
    config.auth = AuthConfig(access_id="AK", secret_access_key="SK", project="project",
                             endpoint="https://service.example/api")
    config.default_project = "project"
    config.result_read_timeout = result_read_timeout
    monkeypatch.setattr(ODPS, "get_logview_host", lambda *a, **kw: None)
    monkeypatch.setattr(ODPS, "get_job_insight_host", lambda *a, **kw: None, raising=False)
    monkeypatch.setattr("requests.sessions.Session.send", lambda *a, **kw: pytest.fail("unexpected HTTP"))
    backend = OdpsBackend(config)
    instance = backend.client.get_instance("completed-job")
    from datetime import datetime

    object.__setattr__(instance, "start_time", datetime(2026, 11, 12))
    object.__setattr__(instance, "end_time", datetime(2026, 11, 12))
    from urllib3.exceptions import ProtocolError, ReadTimeoutError

    cause = {"tls": requests.exceptions.SSLError("TLS failed"),
             "timeout": requests.Timeout("result timed out"),
             "permission": NoPermission("result access denied"),
             "stream_timeout": ReadTimeoutError(None, None, "stream timed out"),
             "stream_disconnect": ProtocolError("stream disconnected")}[failure]
    observed = []
    prewarmed_session = instance._client.session
    from urllib3.util.retry import Retry

    for adapter in prewarmed_session.adapters.values():
        monkeypatch.setattr(adapter, "max_retries", Retry(total=4))
    original = (options.connect_timeout, options.read_timeout, options.retry_times,
                options.tunnel.legacy_fallback_timeout)

    class BrokenStream:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def __iter__(self):
            raise cause

    def open_reader(instance):
        assert instance._client.session is not prewarmed_session
        assert all(adapter.max_retries.total == 0 for adapter in instance._client.session.adapters.values())
        observed.append((options.connect_timeout, options.read_timeout, options.retry_times,
                         options.tunnel.legacy_fallback_timeout))
        if failure.startswith("stream_"):
            return BrokenStream()
        raise cause

    monkeypatch.setattr("requests.sessions.Session.request", lambda *a, **kw: pytest.fail("unexpected HTTP"))
    monkeypatch.setattr(ODPS, "run_sql", lambda *a, **kw: instance)
    monkeypatch.setattr(Instance, "wait_for_success", lambda *a, **kw: None)
    monkeypatch.setattr(Instance, "open_reader", open_reader)
    monkeypatch.setattr(Instance, "get_task_results", lambda *a, **kw: {"SQLTask": "diagnostic text"})
    monkeypatch.setattr(Instance, "get_logview_address", lambda *a, **kw: None)
    monkeypatch.setattr(Instance, "get_task_cost", lambda *a, **kw: None)
    with pytest.raises(MaxCError) as caught:
        backend.execute_query("SELECT value FROM table_name", project="project", max_rows=2, dry_run=False)
    assert caught.value.to_payload().code == ("PERMISSION_DENIED" if failure == "permission" else "BACKEND_CONNECTION_ERROR")
    assert caught.value.__cause__ is cause
    assert caught.value.instance_id == "completed-job"
    assert len(observed) == 1
    connect_timeout, read_timeout, retry_times, fallback_timeout = observed[0]
    assert 0 < connect_timeout <= 30
    assert read_timeout == result_read_timeout
    assert retry_times == 0
    assert fallback_timeout == result_read_timeout
    assert instance._client.session is prewarmed_session
    assert all(adapter.max_retries.total == 4 for adapter in prewarmed_session.adapters.values())
    assert (options.connect_timeout, options.read_timeout, options.retry_times,
            options.tunnel.legacy_fallback_timeout) == original


@pytest.mark.parametrize("job_id", ["completed-job", "completed-session@2"])
def test_job_result_uses_configured_read_timeout_after_short_status_requests(job_id):
    from types import SimpleNamespace

    from odps import options

    instance = _FakeInstance(CsvRecordReader(schema=None, stream="value\n42\n"))
    instance.id = job_id
    original_read_timeout = options.read_timeout
    original_open_reader = instance.open_reader

    def open_reader():
        assert options.read_timeout == 600
        assert options.tunnel.legacy_fallback_timeout == 600
        assert options.retry_times == 0
        return original_open_reader()

    instance.open_reader = open_reader

    class Backend(_StubBackend):
        config = SimpleNamespace(result_read_timeout=600)
        fetch_job_result = JobMixin.fetch_job_result

        def _get_instance(self, requested_id, **kwargs):
            assert requested_id == job_id
            assert options.read_timeout <= 30
            return instance

        def _instance_to_job_info(self, _instance, **kwargs):
            assert options.read_timeout <= 30
            return SimpleNamespace(status="success")

        def _rehydrate_sqlrt_result_instance(self, _instance):
            return _instance

        def _safe_sql(self, _instance):
            return "SELECT value FROM table_name"

    result = Backend().fetch_job_result(job_id, max_rows=2)
    assert result.rows == [{"value": "42"}]
    assert options.read_timeout == original_read_timeout


def test_csv_fallback_reader_yields_rows_and_schema() -> None:
    """The data-loss bug: tunnel-timeout fallback returns CsvRecordReader,
    which has no `.schema` attribute. Backend must derive schema from
    `_csv_columns` and return the actual rows instead of an empty result.
    """
    csv_text = "chain_id,sales_cnt\n96052793,42\n"
    reader = CsvRecordReader(schema=None, stream=csv_text)

    result = _run(reader, sql="SELECT chain_id, sales_cnt FROM t WHERE chain_id=96052793")

    assert [col["name"] for col in result.schema] == ["chain_id", "sales_cnt"]
    assert result.rows == [{"chain_id": "96052793", "sales_cnt": "42"}]
    assert result.returned_rows == 1
    assert result.total_rows == 1
    assert result.has_more is False


@pytest.mark.parametrize("from_service", [False, True])
def test_job_reads_native_timestamp_in_original_session_timezone(monkeypatch, from_service):
    from contextlib import contextmanager
    from types import SimpleNamespace
    from zoneinfo import ZoneInfo

    from odps import options
    from odps.config import option_context
    from odps.models.tasks import SQLTask
    from odps.utils import MillisecondsConverter

    session_zone = ZoneInfo("UTC")
    process_zone = ZoneInfo("Asia/Shanghai")
    monkeypatch.setenv("TIMEZONE", process_zone.key)

    class TimestampReader:
        schema = SimpleNamespace(columns=[SimpleNamespace(name="ts", type="timestamp")])

        def __iter__(self):
            value = MillisecondsConverter().from_milliseconds(1796616000123)
            yield SimpleNamespace(values=[value])

    class CompletedInstance(_FakeInstance):
        tasks = (
            [SQLTask(properties={"settings": '{"odps.sql.timezone": "UTC"}'})]
            if from_service else []
        )

        def get_sql_query(self):
            return "SELECT ts FROM t"

        @contextmanager
        def open_reader(self):
            assert options.local_timezone == session_zone
            yield TimestampReader()

    instance = CompletedInstance(reader=None)

    class Backend(_StubBackend):
        def _get_instance(self, job_id, **kwargs):
            assert job_id == instance.id
            return instance

        def _instance_to_job_info(self, instance, **kwargs):
            return SimpleNamespace(status="success")

        def _rehydrate_sqlrt_result_instance(self, instance):
            return instance

    # When present, the server's original task setting takes precedence over
    # a stale local record (for example, after an idempotent resubmission).
    stored_zone = process_zone if from_service else session_zone
    with option_context({"local_timezone": process_zone}):
        result = Backend().fetch_job_result(
            instance.id, max_rows=1, session_context={"sql_timezone": stored_zone.key},
        )
        assert options.local_timezone == process_zone
    assert result.rows == [{"ts": "2026-12-07T04:00:00.123000+00:00"}]


def test_csv_fallback_reader_handles_multiple_rows() -> None:
    csv_text = "a,b,c\n1,x,foo\n2,y,bar\n3,z,baz\n"
    reader = CsvRecordReader(schema=None, stream=csv_text)

    result = _run(reader)

    assert [col["name"] for col in result.schema] == ["a", "b", "c"]
    assert result.rows == [
        {"a": "1", "b": "x", "c": "foo"},
        {"a": "2", "b": "y", "c": "bar"},
        {"a": "3", "b": "z", "c": "baz"},
    ]
    assert result.returned_rows == 3


def test_csv_fallback_reader_respects_offset_and_max_rows() -> None:
    csv_text = "n\n0\n1\n2\n3\n4\n"
    reader = CsvRecordReader(schema=None, stream=csv_text)

    result = _run(reader, max_rows=2, offset=1)

    assert [col["name"] for col in result.schema] == ["n"]
    assert result.rows == [{"n": "1"}, {"n": "2"}]
    assert result.returned_rows == 2


def test_tunnel_reader_path_still_uses_reader_schema() -> None:
    """Tunnel-success path: reader exposes a populated `.schema.columns`.
    Schema must come from there (with real types), not from `_csv_columns`.
    """

    class _Column:
        def __init__(self, name: str, type_: str) -> None:
            self.name = name
            self.type = type_

    class _Schema:
        columns = [_Column("id", "bigint"), _Column("name", "string")]

    class _Record:
        def __init__(self, values):
            self.values = values

    class _TunnelReader:
        schema = _Schema()
        count = 2

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def __iter__(self):
            return iter([_Record([1, "alice"]), _Record([2, "bob"])])

    result = _run(_TunnelReader())

    assert result.schema == [
        {"name": "id", "type": "bigint", "comment": ""},
        {"name": "name", "type": "string", "comment": ""},
    ]
    assert result.rows == [{"id": 1, "name": "alice"}, {"id": 2, "name": "bob"}]
    assert result.total_rows == 2
    assert result.returned_rows == 2


@pytest.mark.parametrize(
    ("sql", "operation"),
    [
        ("CREATE TABLE IF NOT EXISTS t (id BIGINT)", "CREATE"),
        ("SET odps.sql.type.system.odps2=true; CREATE TABLE t (id BIGINT)", "CREATE"),
        ("CLONE TABLE source TO target IF EXISTS OVERWRITE", "CLONE"),
        ("RESTORE TABLE source TO VERSION AS OF 3", "RESTORE"),
        ("KILL 20260830123456789gabcdef", "KILL"),
        ("ALIAS resource_name AS resource_alias", "ALIAS"),
        ("MSCK REPAIR TABLE external_table ADD PARTITIONS", "MSCK"),
        ("UNLOAD FROM (SELECT * FROM source) INTO LOCATION 'oss://bucket/path'", "UNLOAD"),
        ("SETPROJECT odps.sql.allow.fullscan=true", "SETPROJECT"),
    ],
)
def test_write_statement_does_not_open_result_reader(sql: str, operation: str) -> None:
    """A successful DDL job has no result set, so PyODPS must not open a reader."""

    class _WriteInstance(_FakeInstance):
        def open_reader(self):
            raise AssertionError("result reader must not be opened for a write statement")

    instance = _WriteInstance(reader=None)
    result = _StubBackend()._instance_to_query_result(
        instance,
        project="test_project",
        max_rows=100,
        sql=sql,
        elapsed_ms=12,
    )

    assert result.rows == []
    assert result.schema == []
    assert result.total_rows == 0
    assert result.returned_rows == 0
    assert result.extra_metadata["result_kind"] == "statement"
    assert result.extra_metadata["statement_operation"] == operation


def test_script_with_select_before_cleanup_write_still_reads_result() -> None:
    reader = CsvRecordReader(schema=None, stream="value\n1\n")
    result = _run(
        reader,
        sql=(
            "CREATE TABLE IF NOT EXISTS t (id BIGINT); "
            "SELECT 1 AS value; DROP TABLE t"
        ),
    )

    assert result.rows == [{"value": "1"}]
    assert "result_kind" not in result.extra_metadata


def test_script_with_cte_select_before_cleanup_write_still_reads_result() -> None:
    reader = CsvRecordReader(schema=None, stream="value\n1\n")
    result = _run(
        reader,
        sql=(
            "CREATE TABLE t (value BIGINT); "
            "WITH c AS (SELECT 1 AS value) SELECT * FROM c; "
            "DROP TABLE t"
        ),
    )

    assert result.rows == [{"value": "1"}]
    assert "result_kind" not in result.extra_metadata


@pytest.mark.parametrize(
    "sql",
    [
        "WITH c AS (SELECT value FROM update_log) SELECT * FROM c",
        "WITH alias AS (SELECT 1 AS value) SELECT * FROM alias",
        "WITH c AS (SELECT value AS kill FROM source) SELECT * FROM c",
        "WITH c AS (SELECT load(value) AS value FROM source) SELECT * FROM c",
    ],
)
def test_cte_identifiers_and_udfs_still_read_result(sql: str) -> None:
    reader = CsvRecordReader(schema=None, stream="value\n1\n")
    result = _run(reader, sql=sql)

    assert result.rows == [{"value": "1"}]
    assert "result_kind" not in result.extra_metadata


def test_script_result_branch_takes_precedence_over_write_branch() -> None:
    reader = CsvRecordReader(schema=None, stream="value\n1\n")
    result = _run(
        reader,
        sql=(
            "IF (true) SELECT 1 AS value; "
            "ELSE INSERT INTO target SELECT * FROM source;"
        ),
    )

    assert result.rows == [{"value": "1"}]
    assert "result_kind" not in result.extra_metadata


@pytest.mark.parametrize(
    "sql",
    [
        "IF (true) INSERT INTO t SELECT * FROM source",
        (
            "FROM source "
            "INSERT INTO t1 SELECT id WHERE kind = 1 "
            "INSERT INTO t2 SELECT id WHERE kind = 2"
        ),
        (
            "WITH c AS (SELECT * FROM source) FROM c "
            "INSERT INTO t1 SELECT id INSERT INTO t2 SELECT id"
        ),
        "IF (c1) IF (c2) INSERT INTO t SELECT * FROM source",
        "BEGIN IF (true) INSERT INTO t SELECT * FROM source",
        "IF (true) INSERT INTO t SELECT CASE WHEN 1=1 THEN 1 ELSE 0 END",
    ],
)
def test_resultless_script_writes_do_not_open_reader(sql: str) -> None:
    class _ScriptWriteInstance(_FakeInstance):
        def open_reader(self):
            raise AssertionError("result reader must not be opened for script writes")

    result = _StubBackend()._instance_to_query_result(
        _ScriptWriteInstance(reader=None),
        project="test_project",
        max_rows=100,
        sql=sql,
        elapsed_ms=12,
    )

    assert result.rows == []
    assert result.extra_metadata["result_kind"] == "statement"
    assert result.extra_metadata["statement_operation"] == "INSERT"


@pytest.mark.parametrize(
    "sql",
    [
        "@i BIGINT; @i := 1;",
        "@t TABLE(id BIGINT); @t := SELECT 1 AS id;",
        "IF (cond) @t := SELECT 1 AS id;",
        "FUNCTION my_add(@a BIGINT) AS @a + 1;",
        (
            "CREATE TEMPORARY FUNCTION foo AS 'com.example.Foo' USING\n"
            "#CODE ('lang'='JAVA')\n"
            "public class Foo { public Long evaluate(Long v) { return v + 1; } }\n"
            "#END CODE;"
        ),
    ],
)
def test_script_local_declarations_do_not_open_reader(sql: str) -> None:
    class _ScriptDeclarationInstance(_FakeInstance):
        def open_reader(self):
            raise AssertionError("result reader must not be opened for script declarations")

    result = _StubBackend()._instance_to_query_result(
        _ScriptDeclarationInstance(reader=None),
        project="test_project",
        max_rows=100,
        sql=sql,
        elapsed_ms=12,
    )

    assert result.rows == []
    assert result.extra_metadata["result_kind"] == "statement"
    assert result.extra_metadata["statement_operation"] == "SCRIPT"


@pytest.mark.parametrize(
    "sql",
    [
        "@t TABLE(id BIGINT); @t := SELECT 1 AS id; SELECT * FROM @t;",
        "FUNCTION my_add(@a BIGINT) AS @a + 1; SELECT my_add(1) AS value;",
        (
            "CREATE TEMPORARY FUNCTION foo AS 'com.example.Foo' USING\n"
            "#CODE ('lang'='JAVA')\n"
            "public class Foo { public Long evaluate(Long v) { return v + 1; } }\n"
            "#END CODE; SELECT foo(1) AS value;"
        ),
    ],
)
def test_script_local_declarations_with_output_still_open_reader(sql: str) -> None:
    reader = CsvRecordReader(schema=None, stream="value\n1\n")
    result = _run(reader, sql=sql)

    assert result.rows == [{"value": "1"}]
    assert "result_kind" not in result.extra_metadata


def test_if_select_with_case_expression_still_opens_reader() -> None:
    reader = CsvRecordReader(schema=None, stream="value\n1\n")
    result = _run(
        reader,
        sql="IF (true) SELECT CASE WHEN 1=1 THEN 1 ELSE 0 END AS value;",
    )

    assert result.rows == [{"value": "1"}]
    assert "result_kind" not in result.extra_metadata


def test_missing_sql_uses_authoritative_non_select_marker() -> None:
    class _NonSelectInstance(_FakeInstance):
        _is_select = False

        def open_reader(self):
            raise AssertionError("result reader must not be opened for a non-select instance")

    result = _StubBackend()._instance_to_query_result(
        _NonSelectInstance(reader=None, task_results={}),
        project="test_project",
        max_rows=100,
        sql="",
        elapsed_ms=12,
    )

    assert result.rows == []
    assert result.extra_metadata["result_kind"] == "statement"
    assert "statement_operation" not in result.extra_metadata


def test_missing_sql_without_non_select_marker_still_opens_reader() -> None:
    class _UnknownInstance(_FakeInstance):
        def open_reader(self):
            raise RuntimeError("reader failed for unknown statement")

    with pytest.raises(Exception, match="reader failed for unknown statement"):
        _StubBackend()._instance_to_query_result(
            _UnknownInstance(reader=None),
            project="test_project",
            max_rows=100,
            sql="",
            elapsed_ms=12,
        )


def test_query_like_statement_still_opens_result_reader() -> None:
    """Do not turn reader failures for query-like statements into false success."""

    class _FailingInstance(_FakeInstance):
        def open_reader(self):
            raise RuntimeError("reader failed")

    instance = _FailingInstance(reader=None)
    with pytest.raises(Exception, match="reader failed"):
        _StubBackend()._instance_to_query_result(
            instance,
            project="test_project",
            max_rows=100,
            sql="SHOW TABLES",
            elapsed_ms=12,
        )


# ---------------------------------------------------------------------------
# Raw task-result degradation: when the CSV reader cannot parse a successful
# job's result text (e.g. SHOW INDEXES multi-column col_names contain unquoted
# commas and PyODPS raises IndexError while casting), fall back to returning
# the raw task result verbatim instead of failing the query.
# ---------------------------------------------------------------------------

SHOW_INDEXES_MULTI_COLUMN_HEADER = (
    "idx_name,tab_name,col_names,idx_tab_name,idx_type,comment\n"
)
SHOW_INDEXES_MULTI_COLUMN_ROW = (
    "vidx,tbl,c1,c2,vidx_idx,VECTOR,\n"
)


def test_csv_index_error_degrades_to_raw_task_result() -> None:
    """The SHOW INDEXES crash: data rows have more CSV fields than the header,
    so CsvRecordReader raises IndexError mid-iteration. The job succeeded, so
    the envelope must carry the raw result text with an explanatory warning.
    """
    raw = SHOW_INDEXES_MULTI_COLUMN_HEADER + SHOW_INDEXES_MULTI_COLUMN_ROW
    reader = CsvRecordReader(schema=None, stream=raw)
    result = _run(
        reader,
        sql="SHOW INDEXES ON proj.default.tbl",
        task_results={"AnonymousSQLTask": raw},
    )

    assert [col["name"] for col in result.schema] == ["task_name", "result"]
    assert result.rows == [{"task_name": "AnonymousSQLTask", "result": raw}]
    assert result.total_rows == 1
    assert result.extra_metadata["result_kind"] == "raw_task_result"
    assert any("raw task result" in w for w in result.warnings), result.warnings
    assert any("IndexError" in w or "index out of range" in w for w in result.warnings), (
        result.warnings
    )


def test_real_pyodps_indexerror_on_unquoted_comma_row_degrades() -> None:
    """End-to-end through the real PyODPS reader: a row whose values contain
    unquoted commas must degrade rather than propagate IndexError."""
    raw = (
        "a,b\n"
        '1,"x"\n'
        "2,x,y,z\n"  # extra unquoted fields -> IndexError inside _cast_value
    )
    reader = CsvRecordReader(schema=None, stream=raw)
    with pytest.raises(IndexError):
        list(reader)  # sanity: the bare reader genuinely fails

    result = _run(
        CsvRecordReader(schema=None, stream=raw),
        sql="SHOW INDEXES ON t",
        task_results={"SQLTask_1": raw},
    )
    assert result.rows[0]["result"] == raw
    assert result.extra_metadata["result_kind"] == "raw_task_result"


def test_reader_failure_without_task_result_text_still_raises() -> None:
    """Degradation requires actual result text; empty or unreadable task
    results keep the original error translation so real failures are not
    masked as success."""
    reader = CsvRecordReader(schema=None, stream="a,b\n1,2,3\n")
    with pytest.raises(Exception, match="list index out of range"):
        _run(reader, sql="SHOW INDEXES ON t", raise_on_task_results=True)

    # Whitespace-only task results are treated as absent: the header row is
    # consumed by the lazy column load, so iteration yields no records and the
    # bare reader never raises. A genuinely unparseable body must still fail.
    with pytest.raises(Exception, match="list index out of range"):
        _run(
            CsvRecordReader(schema=None, stream="hdr\nx\na,b\n1,2,3\n"),
            sql="SHOW INDEXES ON t",
            task_results={"AnonymousSQLTask": "   \n"},
        )


def test_degraded_offset_and_max_rows_apply_to_task_rows() -> None:
    raw_a = "a,b\n1,2,3\n"
    raw_b = "a,b\n4,5,6\n"
    reader = CsvRecordReader(schema=None, stream=raw_a)
    result = _run(
        reader,
        sql="SHOW INDEXES ON t",
        task_results={"taskA": raw_a, "taskB": raw_b},
        max_rows=1,
        offset=1,
    )
    assert [row["task_name"] for row in result.rows] == ["taskB"]
    assert result.total_rows == 2
    assert result.has_more is False


# ---------------------------------------------------------------------------
# Fallback-warning capture: surface pyodps's "tunnel fallback" UserWarning
# into the envelope so agents can see that the result was truncated.
# ---------------------------------------------------------------------------

PYODPS_TIMEOUT_WARNING = (
    "Instance tunnel timed out, will fallback to restricted approach. "
    "10000 records will be limited. You may try merging small files on your "
    "source table. See https://example.invalid/ for more information."
)

PYODPS_UNSUPPORTED_WARNING = (
    "Instance tunnel not supported, will fallback to restricted approach. "
    "10000 records will be limited. See https://example.invalid/ for more."
)

PYODPS_PROTECTION_WARNING = (
    "Project or data under protection, 10000 records will be limited. "
    "Raw error message:\nsome protection error\nSee https://example.invalid/."
)


def test_tunnel_timeout_warning_surfaces_in_result_warnings() -> None:
    """Tunnel-timeout UserWarning emitted during open_reader() must end up
    in `result.warnings` so the envelope's `agent_hints.warnings` shows it.
    """
    reader = CsvRecordReader(schema=None, stream="a,b\n1,foo\n")
    result = _run(reader, warn_on_open=PYODPS_TIMEOUT_WARNING)

    assert any("tunnel timed out" in w.lower() for w in result.warnings), result.warnings
    assert any("10000" in w for w in result.warnings), result.warnings
    # Rows still correctly extracted on top of warning capture
    assert result.rows == [{"a": "1", "b": "foo"}]


def test_tunnel_unsupported_warning_surfaces_in_result_warnings() -> None:
    reader = CsvRecordReader(schema=None, stream="a\n1\n")
    result = _run(reader, warn_on_open=PYODPS_UNSUPPORTED_WARNING)

    assert any("not supported" in w.lower() for w in result.warnings), result.warnings


def test_protection_warning_surfaces_in_result_warnings() -> None:
    reader = CsvRecordReader(schema=None, stream="a\n1\n")
    result = _run(reader, warn_on_open=PYODPS_PROTECTION_WARNING)

    assert any("protection" in w.lower() for w in result.warnings), result.warnings


def test_no_warning_means_empty_result_warnings() -> None:
    """When no fallback warning is emitted, `result.warnings` stays empty."""
    reader = CsvRecordReader(schema=None, stream="a\n1\n")
    result = _run(reader)
    assert result.warnings == []


def test_unrelated_warning_is_not_treated_as_fallback() -> None:
    """A random UserWarning (e.g. deprecation noise from another lib) must
    NOT pollute result.warnings — only known fallback patterns count.
    """
    reader = CsvRecordReader(schema=None, stream="a\n1\n")
    result = _run(reader, warn_on_open="some unrelated noisy warning")
    assert result.warnings == []


def test_fallback_warning_is_still_emitted_to_stderr(capsys) -> None:
    """Capturing the warning into the envelope must NOT silence it on stderr —
    human users running without --json should still see pyodps's diagnostic.
    """
    import warnings as _w

    reader = CsvRecordReader(schema=None, stream="a\n1\n")

    # Force showwarning to write to stderr (pytest's `capsys` reads stderr).
    # Use the default filter so warnings propagate.
    with _w.catch_warnings():
        _w.simplefilter("always")
        _run(reader, warn_on_open=PYODPS_TIMEOUT_WARNING)

    captured = capsys.readouterr()
    assert "Instance tunnel timed out" in captured.err


@pytest.mark.parametrize("offset, expected, has_more", [(0, ["1", "2"], True), (2, ["3", "4"], False), (8, [], False)])
def test_csv_fallback_reports_all_accessible_rows(offset, expected, has_more):
    result = _run(CsvRecordReader(schema=None, stream="a\n1\n2\n3\n4\n"), max_rows=2, offset=offset)
    assert [row["a"] for row in result.rows] == expected
    assert result.total_rows == 4
    assert result.has_more is has_more


def test_raw_task_fallback_first_page_preserves_remaining_tasks():
    raw = "a,b\n1,2,3\n"
    result = _run(CsvRecordReader(schema=None, stream=raw), task_results={"taskA": raw, "taskB": raw}, max_rows=1)
    assert result.total_rows == 2
    assert result.has_more is True



def test_result_conversion_keeps_logview_for_cursor_responses():
    url = "https://logview.example.test/logview/?h=https%3A%2F%2Fservice.example.test%2Fapi&p=test_project&i=fake_instance_id&token=fixture-access"
    instance = _FakeInstance(CsvRecordReader(schema=None, stream="a\n1\n2\n"))
    instance.get_logview_address = lambda: url
    result = _StubBackend()._instance_to_query_result(instance, project="test_project", max_rows=1, offset=1, sql="SELECT a FROM t", elapsed_ms=0)
    assert result.extra_metadata["logview"] == url


@pytest.mark.parametrize("sql", ["CALL approved_operation()", "FUTURE_DIALECT_COMMAND target"])
def test_confirmed_unknown_non_select_with_empty_task_results_completes(sql: str) -> None:
    class _NonSelectInstance(_FakeInstance):
        _is_select = False

        def open_reader(self):
            raise AssertionError("confirmed resultless statements must not open a reader")

    result = _StubBackend()._instance_to_query_result(
        _NonSelectInstance(reader=None, task_results={}),
        project="test_project", max_rows=100, sql=sql, elapsed_ms=1,
    )
    assert result.rows == []
    assert result.job_id == "fake_instance_id"
    assert result.extra_metadata["result_kind"] == "statement"


def test_unknown_non_select_failed_task_result_lookup_is_not_empty_success() -> None:
    class _NonSelectInstance(_FakeInstance):
        _is_select = False

        def open_reader(self):
            raise RuntimeError("original result retrieval failed")

    with pytest.raises(Exception, match="original result retrieval failed"):
        _StubBackend()._instance_to_query_result(
            _NonSelectInstance(reader=None, raise_on_task_results=True),
            project="test_project", max_rows=100,
            sql="CALL approved_operation()", elapsed_ms=1,
        )


def test_unknown_non_select_preserves_nonempty_raw_task_result() -> None:
    class _NonSelectInstance(_FakeInstance):
        _is_select = False

        def open_reader(self):
            raise RuntimeError("structured reader unavailable")

    result = _StubBackend()._instance_to_query_result(
        _NonSelectInstance(reader=None, task_results={"SQLTask": "future result text"}),
        project="test_project", max_rows=100,
        sql="CALL approved_operation()", elapsed_ms=1,
    )
    assert result.extra_metadata["result_kind"] == "raw_task_result"
    assert any("future result text" in str(row) for row in result.rows)


def test_select_marker_preserves_results_for_a_known_write_operation() -> None:
    class _SelectInstance(_FakeInstance):
        _is_select = True

    result = _StubBackend()._instance_to_query_result(
        _SelectInstance(reader=CsvRecordReader(schema=None, stream="value\n1\n")),
        project="test_project", max_rows=100,
        sql="INSERT INTO target VALUES (1)", elapsed_ms=1,
    )
    assert result.rows == [{"value": "1"}]
    assert "result_kind" not in result.extra_metadata


@pytest.mark.parametrize("marker", [None, False, True])
@pytest.mark.parametrize("partitions", [[], ["ds=20261021"], ["ds=20261021", "ds=20261022"]])
def test_show_partitions_preserves_headerless_rows(marker, partitions):
    raw = "\n".join(partitions) + ("\n" if partitions else "")
    # Use the real SDK reader which caused the regression without making its
    # current empty/headerless parsing bugs part of MaxC's permanent contract.
    instance = _FakeInstance(reader=CsvRecordReader(schema=None, stream=raw), task_results={"SQLTask": raw})
    instance._is_select = marker
    result = _StubBackend()._instance_to_query_result(instance, project="test_project", max_rows=100, sql="SHOW PARTITIONS t", elapsed_ms=1)
    assert result.schema == [{"name": "partition", "type": "string", "comment": ""}]
    assert result.rows == [{"partition": p} for p in partitions]
    assert result.total_rows == result.returned_rows == len(partitions)
    assert result.has_more is False
    assert result.extra_metadata.get("result_kind") != "statement"


@pytest.mark.parametrize("offset, expected, has_more", [(0, ["ds=1"], True), (1, ["ds=2"], False), (2, [], False)])
def test_show_partitions_pages_each_partition(offset, expected, has_more):
    result = _run(None, sql="SET odps.sql.type.vector.enable=true; /* scope */ SHOW\nPARTITIONS t", task_results={"SQLTask": "ds=1\r\nds=2\r\n"}, offset=offset, max_rows=1)
    assert result.rows == [{"partition": p} for p in expected]
    assert result.total_rows == 2
    assert result.returned_rows == len(expected)
    assert result.has_more is has_more


@pytest.mark.parametrize("task_results", [{}, {"SQLTask": None}, {"SQLTask": ""}])
def test_show_partitions_successful_empty_task_result_has_schema(task_results):
    result = _run(None, sql="SHOW PARTITIONS t", task_results=task_results)
    assert result.schema[0]["name"] == "partition"
    assert result.rows == []
    assert result.total_rows == 0


def test_show_partitions_lookup_failure_is_not_empty_success():
    with pytest.raises(Exception, match="get_task_results not stubbed"):
        _run(None, sql="SHOW PARTITIONS t", raise_on_task_results=True)


@pytest.mark.parametrize("task_results", [None, [], {"SQLTask": object()}])
def test_show_partitions_invalid_task_results_are_not_empty_success(task_results):
    instance = _FakeInstance(reader=None)
    instance.get_task_results = lambda: task_results
    with pytest.raises(Exception, match="invalid task result"):
        _StubBackend()._instance_to_query_result(instance, project="test_project", max_rows=100, sql="SHOW PARTITIONS t", elapsed_ms=1)


def test_partition_like_select_header_stays_a_real_csv_header():
    result = _run(CsvRecordReader(schema=None, stream="ds=20261021\nvalue\n"), sql="SELECT value AS `ds=20261021` FROM t")
    assert result.rows == [{"ds=20261021": "value"}]


_CREATE_DDL = "CREATE TABLE t (\r\n  id BIGINT,\r\n  label STRING COMMENT '中文,测试'\r\n);\r\n"


@pytest.mark.parametrize("sql", [
    "SHOW CREATE TABLE t",
    "SET odps.sql.type.vector.enable=true; /* DDL */ SHOW\nCREATE TABLE p.t",
])
def test_show_create_preserves_original_ddl_without_opening_a_reader(sql):
    result = _run(None, sql=sql, task_results={"AnonymousSQLTask": _CREATE_DDL})
    assert result.raw_result == _CREATE_DDL
    assert result.extra_metadata["result_kind"] == "text"
    assert result.schema == result.rows == []
    assert result.total_rows == result.returned_rows == 0
    assert result.has_more is False


@pytest.mark.parametrize("command", ["SHOW ROLES", "SHOW PACKAGES"])
def test_show_security_metadata_preserves_the_source_json(command):
    raw = '{"Entries":[{"Name":"quoted, name"}]}\n'
    result = _run(None, sql=command, task_results={"AnonymousSQLTask": raw})
    assert result.raw_result == raw
    assert result.extra_metadata["result_kind"] == "text"
    assert result.rows == result.schema == []


@pytest.mark.parametrize("task_results", [{}, {"SQLTask": None}, {"SQLTask": "  "}])
def test_show_create_missing_ddl_is_an_error_with_original_job(task_results):
    from maxc_cli.exceptions import FeatureUnavailableError

    with pytest.raises(FeatureUnavailableError) as caught:
        _run(None, sql="SHOW CREATE TABLE t", task_results=task_results)
    assert caught.value.instance_id == _FakeInstance.id


def test_empty_select_keeps_tabular_schema_without_raw_result():
    reader = CsvRecordReader(schema=None, stream="id,label\n")
    result = _run(reader, sql="SELECT id, label FROM t WHERE 1 = 0")
    assert [column["name"] for column in result.schema] == ["id", "label"]
    assert result.rows == []
    assert result.raw_result is None


def test_show_partitions_keeps_unicode_separators_inside_partition_value():
    partition = "ds=before\u2028after"
    result = _run(None, sql="SHOW PARTITIONS t", task_results={"SQLTask": partition + "\n"})
    assert result.rows == [{"partition": partition}]


@pytest.mark.parametrize("partitions", [[], ["ds=1"], ["ds=1", "ds=2"]])
def test_completed_job_fetch_recovers_show_partitions_sql(partitions):
    from types import SimpleNamespace

    class _CompletedInstance(_FakeInstance):
        def get_sql_query(self):
            return "SHOW PARTITIONS t"

    instance = _CompletedInstance(
        reader=None, task_results={"SQLTask": "\n".join(partitions)},
    )

    class _JobBackend(_StubBackend):
        fetch_job_result = JobMixin.fetch_job_result
        _safe_sql = JobMixin._safe_sql

        def _get_instance(self, job_id, **kwargs):
            assert job_id == instance.id
            return instance

        def _instance_to_job_info(self, instance, **kwargs):
            return SimpleNamespace(status="success")

        def _rehydrate_sqlrt_result_instance(self, instance):
            return instance

    result = _JobBackend().fetch_job_result(instance.id, max_rows=1, offset=0)
    assert result.sql_executed == "SHOW PARTITIONS t"
    assert result.schema[0]["name"] == "partition"
    assert result.rows == [{"partition": p} for p in partitions[:1]]
    assert result.total_rows == len(partitions)
    assert result.has_more is (len(partitions) > 1)


def test_show_partitions_permission_error_preserves_original_job():
    from odps.errors import NoPermission

    from maxc_cli.exceptions import PermissionDeniedError

    class _DeniedInstance(_FakeInstance):
        def get_task_results(self):
            raise NoPermission("Access denied", request_id="show-partitions-request")

    with pytest.raises(PermissionDeniedError) as caught:
        _StubBackend()._instance_to_query_result(
            _DeniedInstance(reader=None), project="test_project", max_rows=100,
            sql="SHOW PARTITIONS t", elapsed_ms=1,
        )
    assert caught.value.error_code == "PERMISSION_DENIED"
    assert caught.value.instance_id == _DeniedInstance.id
    assert "show-partitions-request" in caught.value.suggestion
