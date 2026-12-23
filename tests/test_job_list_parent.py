"""A qualified child uses the same observation index scope as job top."""
import io
import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from maxc_cli import cli
from maxc_cli.exceptions import BackendConnectionError
from maxc_cli.models import Envelope
from maxc_cli.workflows.operations import OperationWorkflows

pytestmark = pytest.mark.unit


def test_job_list_parent_resolves_same_scope_as_top(monkeypatch, tmp_path):
    app = Mock()
    app.ops_read.return_value = Envelope(command="job.list", status="success", data={})
    monkeypatch.setattr(cli, "MaxCApp", lambda **kwargs: app)
    args = ["job", "list", "--quota", "child", "--parent", "root", "--start", "2026-12-01",
            "--end", "2026-12-02", "--json"]
    assert cli.run(args, cwd=tmp_path, stdout=io.StringIO(), _auto_login_done=True) == 0
    command, operation, request = app.ops_read.call_args.args
    assert (command, operation) == ("job.list", "job_runs_list")
    assert request["quota"] == {"name": "child", "parent": {"name": "root"}}
    assert "project" not in request


@pytest.mark.parametrize("extra", [[], ["--project", "example"], ["--quota", "child", "--anchor-instance", "i"]])
def test_job_parent_requires_child_and_cannot_change_anchor(monkeypatch, tmp_path, extra):
    app = Mock()
    monkeypatch.setattr(cli, "MaxCApp", lambda **kwargs: app)
    stdout = io.StringIO()
    assert cli.run(["job", "list", "--parent", "root", *extra, "--json"], cwd=tmp_path,
                   stdout=stdout, _auto_login_done=True) == 1
    assert json.loads(stdout.getvalue())["error"]["code"] == "VALIDATION_ERROR"
    app.ops_read.assert_not_called()
    app.list_jobs.assert_not_called()


def test_parent_is_verified_before_list_and_only_child_nickname_is_filtered():
    backend = OperationWorkflows()
    child = SimpleNamespace(nickname="child", name="dp_child", parent_nickname="root", parent_name="os_root",
                            parent_id="10", region_id="cn-shanghai", tenant_id="tenant", reload=Mock())
    backend.client = SimpleNamespace(project=None, default_tenant=SimpleNamespace(tenant_id="tenant"),
                                     get_quota=Mock(return_value=child))
    api = SimpleNamespace(region="cn-shanghai", maxcompute=Mock(return_value=(
        {"pageNumber": 1, "pageSize": 50, "totalCount": 0, "jobInfoList": []},
        {"action": "ListJobInfos", "requestId": "fixture"},
    )))
    window = {"start": "2026-12-01T00:00:00Z", "end": "2026-12-01T01:00:00Z"}

    def read(parent):
        return backend._list_job_runs(api, "job_runs_list", {
            "window": window, "quota": {"name": "child", "parent": {"name": parent}},
        })

    with pytest.raises(BackendConnectionError, match="exact Quota scope"):
        read("wrong")
    api.maxcompute.assert_not_called()
    assert read("root")["runs"] == []
    api.maxcompute.assert_called_once()
    assert api.maxcompute.call_args.args[0] == "ListJobInfos"
    assert api.maxcompute.call_args.kwargs["body"] == {"from": 1796083200, "to": 1796086800, "quotaNickname": "child"}
