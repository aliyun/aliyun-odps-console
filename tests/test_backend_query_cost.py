from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from maxc_cli.backends.fe.query import QueryMixin
from maxc_cli.exceptions import ValidationError


@pytest.mark.parametrize("input_size, expected", [(None, None), (0, 0), (1024, 1024)])
def test_native_cost_preserves_missing_input_estimate(input_size, expected):
    cost = SimpleNamespace(input_size=input_size, complexity=1, udf_num=1)
    calls = []

    def execute_sql_cost(sql, **kwargs):
        calls.append((sql, kwargs))
        return cost

    backend = QueryMixin()
    backend.client = SimpleNamespace(execute_sql_cost=execute_sql_cost)

    result = backend.estimate_query_cost("SELECT foo('x');", project="test_project")

    assert result["estimated_input_size_bytes"] == expected
    assert result["sql_complexity"] == 1
    assert result["sql_udf_num"] == 1
    assert calls == [("SELECT foo('x');", {"project": "test_project", "hints": {}})]


def test_timezone_reaches_sql_cost_and_submit_and_allows_explicit_set(monkeypatch):
    monkeypatch.setenv("TIMEZONE", "America/Los_Angeles")
    backend = QueryMixin()
    backend.client = SimpleNamespace(
        execute_sql_cost=Mock(return_value=SimpleNamespace(input_size=1, complexity=1, udf_num=0)),
        run_sql=Mock(return_value=SimpleNamespace(id="job1")),
    )
    backend._safe_logview = lambda _: None

    backend.estimate_query_cost("SELECT CURRENT_TIMEZONE();", project="test_project")
    assert backend.client.execute_sql_cost.call_args.kwargs["hints"] == {
        "odps.sql.timezone": "America/Los_Angeles",
    }
    backend.submit_query("SELECT CURRENT_TIMEZONE();", project="test_project")
    assert backend.client.run_sql.call_args.kwargs["hints"] == {
        "odps.sql.timezone": "America/Los_Angeles",
    }

    monkeypatch.setenv("TIMEZONE", "invalid-zone")
    backend.estimate_query_cost(
        "SET ODPS.SQL.TIMEZONE=Asia/Shanghai; SELECT CURRENT_TIMEZONE();",
        project="test_project",
    )
    assert backend.client.execute_sql_cost.call_args.kwargs["hints"] == {
        "odps.sql.timezone": "Asia/Shanghai",
    }
    with pytest.raises(ValidationError, match="TIMEZONE"):
        backend.estimate_query_cost("SELECT CURRENT_TIMEZONE();", project="test_project")
