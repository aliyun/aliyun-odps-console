"""Tests for src/maxc_cli/backends/fe/meta.py best-effort helpers.

These helpers (_table_head, _list_partitions, _max_partition_spec) are
deliberately tolerant of ODPS errors — sample rows and partition lists
are optional enrichment for describe_table. But they MUST NOT swallow
unrelated Python bugs (TypeError, AttributeError, etc.), or a real
implementation defect will silently degrade describe output instead
of surfacing.
"""

from datetime import datetime, timezone

import pytest
from odps.errors import ODPSError
from odps.rest import RestClient

from maxc_cli.backends.fe.meta import MetaMixin
from maxc_cli.backends.fe.request import TableDataRestClient
from maxc_cli.config import TableColumn, TableDefinition


class _StubMeta(MetaMixin):
    """Bind the private helpers without invoking OdpsBackend.__init__."""


def _stub():
    return _StubMeta.__new__(_StubMeta)


class _Schema:
    columns = []


class _HeadOdpsErrorTable:
    table_schema = _Schema()

    def head(self, limit):
        raise ODPSError("simulated ODPS read failure")


class _HeadPythonBugTable:
    table_schema = _Schema()

    def head(self, limit):
        raise TypeError("real python bug — accidental misuse")


class _PartitionsOdpsErrorTable:
    def iterate_partitions(self):
        raise ODPSError("simulated ODPS metadata failure")


class _PartitionsPythonBugTable:
    def iterate_partitions(self):
        raise TypeError("real python bug — accidental misuse")


def test_table_head_swallows_odps_error():
    result = _stub()._table_head(_HeadOdpsErrorTable(), limit=2)
    assert result == []


def test_table_head_propagates_python_bug():
    with pytest.raises(TypeError, match="real python bug"):
        _stub()._table_head(_HeadPythonBugTable(), limit=2)


@pytest.mark.parametrize(
    ("action", "params", "expected"),
    [
        ("data", {"linenum": 2, "schema_name": "analytics"}, {"linenum": 2, "curr_schema": "analytics"}),
        ("data", {"linenum": 2, "curr_schema": "analytics"}, {"linenum": 2, "curr_schema": "analytics"}),
        ("data", {"linenum": 2}, {"linenum": 2}),
        ("data", {"schema_name": "analytics"}, {"schema_name": "analytics"}),
        ("partitions", {"linenum": 2, "schema_name": "analytics"}, {"linenum": 2, "schema_name": "analytics"}),
    ],
)
def test_table_data_rest_client_rewrites_only_legacy_sampling(monkeypatch, action, params, expected):
    def forward(_client, url, *, stream, **kwargs):
        assert url == "https://example.invalid/table"
        assert stream is True
        assert kwargs == {"action": action, "params": expected, "timeout": 3}
        return "response"

    monkeypatch.setattr(RestClient, "get", forward)
    client = TableDataRestClient.__new__(TableDataRestClient)
    original_params = params.copy()
    assert client.get("https://example.invalid/table", stream=True, action=action, params=params, timeout=3) == "response"
    assert params == original_params


def test_list_partitions_swallows_odps_error():
    result = _stub()._list_partitions(_PartitionsOdpsErrorTable(), limit=20)
    assert result == []


def test_list_partitions_propagates_python_bug():
    with pytest.raises(TypeError, match="real python bug"):
        _stub()._list_partitions(_PartitionsPythonBugTable(), limit=20)


class _MaxPartitionOdpsErrorTable:
    def get_max_partition(self, **kwargs):
        raise ODPSError("simulated max-partition failure")


class _MaxPartitionPythonBugTable:
    # AttributeError is a realistic "Python bug" shape — TypeError can't be
    # used here because it has special meaning ("kwarg unsupported, try
    # next signature") in _max_partition_spec's loop.
    def get_max_partition(self, **kwargs):
        raise AttributeError("real python bug — accidental misuse")


def test_max_partition_spec_swallows_odps_error():
    assert _stub()._max_partition_spec(_MaxPartitionOdpsErrorTable()) is None


def test_max_partition_spec_propagates_python_bug():
    with pytest.raises(AttributeError, match="real python bug"):
        _stub()._max_partition_spec(_MaxPartitionPythonBugTable())


def test_latest_partition_fast_path_leaves_unlisted_partition_count_unknown(monkeypatch):
    backend = _stub()
    monkeypatch.setattr(backend, "_max_partition_spec", lambda _: "ds='20261203'")
    definition = TableDefinition("events", "", partition_columns=[TableColumn("ds", "string")])

    result, _ = backend._latest_partition_info_from_table(object(), definition)

    assert result["latest_partition_values"] == {"ds": "20261203"}
    assert result["latest_partition_source"] == "odps_get_max_partition"
    assert result["visible_partition_count"] is None

    monkeypatch.setattr(backend, "_max_partition_spec", lambda _: None)
    monkeypatch.setattr(backend, "_list_partitions", lambda _, *, limit: [])
    result, _ = backend._latest_partition_info_from_table(object(), definition)
    assert result["visible_partition_count"] == 0


def test_describe_table_metadata_does_not_read_rows_or_partition_values():
    class Column:
        def __init__(self, name, type_name):
            self.name = name
            self.type = type_name
            self.comment = ""

    class Schema:
        columns = [Column("id", "bigint")]
        partitions = [Column("ds", "string")]

    class Table:
        name = "orders"
        comment = "Orders"
        table_schema = Schema()
        owner = "owner"
        creation_time = datetime(2026, 10, 1, tzinfo=timezone.utc)
        last_meta_modified_time = datetime(2026, 10, 2, tzinfo=timezone.utc)
        last_data_modified_time = datetime(2026, 10, 3, tzinfo=timezone.utc)
        is_virtual_view = False
        size = 128
        lifecycle = None

        def head(self, *_args, **_kwargs):
            raise AssertionError("metadata-only describe must not read rows")

        def iterate_partitions(self, *_args, **_kwargs):
            raise AssertionError("metadata-only describe must not list partitions")

    backend = _stub()
    backend._get_table = lambda *_args, **_kwargs: Table()

    result = backend.describe_table_metadata("orders", project="p", schema="s")

    assert result.name == "orders"
    assert result.created_at == "2026-10-01T00:00:00+00:00"
    assert result.last_metadata_modified_at == "2026-10-02T00:00:00+00:00"
    assert result.updated_at == "2026-10-03T00:00:00+00:00"
    assert [column.name for column in result.columns] == ["id"]
    assert [column.name for column in result.partition_columns] == ["ds"]
    assert result.sample_rows == []
    assert result.partitions == []
