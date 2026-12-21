"""A MaxQA Tunnel session may open successfully and reject its first data GET."""

from types import SimpleNamespace

import pytest
from odps import options
from odps.config import option_context
from odps.errors import NoPermission

from maxc_cli.backends.fe.job import JobMixin
from maxc_cli.bootstrap import OdpsBackend
from maxc_cli.exceptions import PermissionDeniedError

pytestmark = pytest.mark.unit

PROTECTED = "Authorization Failed [4002,4019,4021], You have NO privilege 'odps:Read' on result"
RESTRICTED = {"tunnel": True, "limit": True, "reopen": True}


class Backend(JobMixin):
    config = SimpleNamespace(result_read_timeout=30)
    _task_cost = OdpsBackend._task_cost
    _instance_to_query_result = OdpsBackend._instance_to_query_result


class Reader:
    schema = SimpleNamespace(columns=[SimpleNamespace(name="n", type="bigint")])

    def __init__(self, count=4, rows=(), error=None):
        self.count, self.rows, self.error = count, rows, error
        self.closed = False

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.closed = True

    def __iter__(self):
        for n in self.rows:
            yield SimpleNamespace(values=[n])
        if self.error:
            raise self.error


class Instance:
    id = "sample_mcqa"
    start_time = end_time = None

    def __init__(self, initial, restricted=None):
        self.initial, self.restricted = initial, restricted
        self.calls = []

    def open_reader(self, **kwargs):
        self.calls.append(kwargs)
        if len(self.calls) == 1:
            return self.initial
        assert len(self.calls) == 2 and self.initial.closed
        assert kwargs == RESTRICTED
        return self.restricted

    def get_task_cost(self):
        return None

    def get_task_results(self):
        return {"task": "never turn a permission failure into a raw result"}


def fetch(inst, offset=0, size=2):
    return Backend()._instance_to_query_result(
        inst, project="example", max_rows=size, offset=offset, sql="select n from input", elapsed_ms=0,
    )


def test_maxqa_protected_page_reopens_once_preserving_offset_and_count():
    first = Reader(rows=[99], error=NoPermission(PROTECTED, request_id="req-protected"))
    job = Instance(first, Reader(rows=range(4)))
    result = fetch(job, offset=1)
    assert result.rows == [{"n": 1}, {"n": 2}]
    assert result.total_rows == 4 and result.has_more and result.job_id == job.id
    assert job.calls == [{}, RESTRICTED] and job.restricted.closed
    assert any("4021" in w and "req-protected" in w for w in result.warnings)


def test_last_page_does_not_assume_a_fixed_limit():
    job = Instance(Reader(10001, error=NoPermission(PROTECTED)), Reader(10001, range(10001)))
    page = fetch(job, offset=10000)
    assert page.rows == [{"n": 10000}] and page.total_rows == 10001 and not page.has_more


@pytest.mark.parametrize("restricted", [
    Reader(4, error=ValueError("bad page")), Reader(None),
    Reader(2, [1, 2]), Reader(4, [1]), Reader(-1, [1, 2]), Reader(4, []),
])
def test_inconsistent_or_short_limited_page_preserves_original_denial(restricted):
    denial = NoPermission(PROTECTED, request_id="original")
    job = Instance(Reader(error=denial), restricted)
    with pytest.raises(PermissionDeniedError) as caught:
        fetch(job)
    assert caught.value.__cause__ is denial
    assert job.calls == [{}, RESTRICTED] and restricted.closed


@pytest.mark.parametrize("job_id,message,limit,count", [
    ("offline", PROTECTED, None, 4),
    ("sample_mcqa", PROTECTED.replace("4021", "40210"), None, 4),
    ("sample_mcqa", PROTECTED.replace("odps:Read", "odps:Select"), None, 4),
    ("sample_mcqa", PROTECTED.replace("odps:Read", "odps:Select") + " 'odps:Read'", None, 4),
    ("sample_mcqa", "access denied, request 4021", None, 4),
    ("sample_mcqa", PROTECTED, False, 4),
    ("sample_mcqa", PROTECTED, True, 4),
    ("sample_mcqa", PROTECTED, None, -1),
])
def test_other_denials_or_explicit_preferences_do_not_retry(job_id, message, limit, count):
    denial = NoPermission(message)
    job = Instance(Reader(count, error=denial))
    job.id = job_id
    with option_context():
        options.tunnel.limit_instance_tunnel = limit
        with pytest.raises(PermissionDeniedError) as caught:
            fetch(job)
    assert caught.value.__cause__ is denial and job.calls == [{}]


def test_second_denial_is_terminal():
    second = NoPermission(PROTECTED, request_id="second")
    job = Instance(Reader(error=NoPermission(PROTECTED)), Reader(error=second))
    with pytest.raises(PermissionDeniedError) as caught:
        fetch(job)
    assert caught.value.__cause__ is second
    assert job.calls == [{}, RESTRICTED]


def test_ordinary_maxqa_read_stays_on_default_reader():
    job = Instance(Reader(rows=range(4)))
    assert fetch(job).rows == [{"n": 0}, {"n": 1}]
    assert job.calls == [{}]
