"""Read only the requested job evidence and retain each source receipt."""

import json
from io import StringIO
from unittest.mock import Mock

import pytest

from maxc_cli.cli import run
from maxc_cli.exceptions import (
    BackendConnectionError,
    FeatureUnavailableError,
    NotFoundError,
    PermissionDeniedError,
    ValidationError,
)
from maxc_cli.workflows.operation_sources import OperationSources
from maxc_cli.workflows.operations import OperationWorkflows

pytestmark = pytest.mark.unit

TARGET = {"project": "demo", "instanceId": "job01"}
REGION = "cn-hangzhou"
PARSER = {"action": "GetTaskType", "requestId": "parser", "provider": "MaxCompute", "region": REGION}
OPERATION = "job_execution_evidence_get"


@pytest.fixture
def backend():
    backend = OperationWorkflows()
    backend.settings = {"region_name": REGION}
    return backend


def read(backend, api, sections, **options):
    return backend._ops_job_evidence(api, OPERATION, {"target": TARGET, "sections": sections, **options})


@pytest.mark.parametrize("response", [
    {}, {"httpCode": 404, "errorCode": "OBJECT_NOT_EXIST"},
    {"data": None}, {"data": ""}, {"data": None, "httpCode": None, "errorCode": None},
])
def test_absent_logview_parser_reports_specific_unavailability(backend, response):
    api = OperationSources(backend)
    api.read = Mock(return_value={**response, "requestId": "parser"})
    with pytest.raises(FeatureUnavailableError, match="No usable parser type") as error:
        read(backend, api, ["instance"])
    assert error.value.context == {**PARSER, "sourceCode": "LOGVIEW_PARSER_UNAVAILABLE"}
    api.read.assert_called_once()


@pytest.mark.parametrize("value", [" ", "SQL/unsafe", 0, False, [], {}, "X" * 101])
def test_malformed_logview_parser_does_not_enable_fallback(backend, value):
    api = OperationSources(backend)
    api.read = Mock(return_value={"data": value, "requestId": "parser"})
    with pytest.raises(BackendConnectionError) as error:
        read(backend, api, ["instance"])
    assert error.value.context == PARSER
    api.read.assert_called_once()


def test_history_sections_return_independent_rows_and_unavailable_source(backend):
    api = OperationSources(backend)
    api.read = Mock(side_effect=[
        {"data": [{"code": "Queued"}], "requestId": "state"},
        {"data": [], "requestId": "ops"},
        {"data": None, "requestId": "parser"},
    ])
    sections = ["substatus-history", "operation-history", "execution-history"]
    result = read(backend, api, sections, limit=10)
    assert list(result["sections"]) == sections
    assert result["sectionStatus"] == dict(zip(sections, ["available", "available", "unavailable"]))
    assert not result["coverage"]["complete"]
    assert result["sections"]["substatus-history"]["data"]["value"] == [{"code": "Queued"}]
    assert result["sections"]["operation-history"]["data"]["value"] == []
    assert result["sections"]["execution-history"]["error"]["context"] == {
        **PARSER, "sourceCode": "LOGVIEW_PARSER_UNAVAILABLE",
    }
    assert [c.args[0] for c in api.read.call_args_list] == ["GetSubStatusHistory", "GetOperationHistory", "GetTaskType"]


@pytest.mark.parametrize("failure", ["identity", "denied"])
def test_job_section_hard_errors_are_nonzero_and_preserve_partial_results(backend, failure):
    api = OperationSources(backend)
    denied = PermissionDeniedError("Cannot inspect this job.", context={"requestId": "blocked"})
    api.read = Mock(side_effect=[
        {"data": {**TARGET, "region": REGION, "signature": "s01"}, "requestId": "job"},
        denied if failure == "denied" else {"data": "SQL", "requestId": "parser"},
        {"data": {"projectName": "demo", "id": "another-job", "regionId": REGION}, "requestId": "instance"},
    ])
    with pytest.raises(PermissionDeniedError if failure == "denied" else BackendConnectionError) as error:
        read(backend, api, ["context", "instance"])
    info = error.value.context
    assert info["sectionStatus"] == {"context": "available", "instance": "failed"}
    assert info["sections"]["context"]["data"]["context"]["signature"] == "s01"
    assert info["sections"]["instance"]["error"]["code"] == error.value.error_code
    assert "another-job" not in json.dumps(info)
    if failure == "denied":
        assert info["requestId"] == "blocked" and api.read.call_count == 2


@pytest.mark.parametrize(("sections", "options"), [
    (["context", "unknown"], {}), (["context", "context"], {}), (["context", []], {}),
    (["context", "mv-refresh"], {"view": {"schema": "s", "name": "v"}}),
    (["context", "instance"], {"limit": 1}), (["timeline", "job-graph"], {"limit": 51}),
    (["context"] * 10, {}),
])
def test_multi_section_validation_precedes_remote_reads(backend, sections, options):
    api = OperationSources(backend)
    api.read = Mock()
    with pytest.raises(ValidationError):
        read(backend, api, sections, **options)
    api.read.assert_not_called()


@pytest.mark.parametrize("args", [
    ["--sections", "context,instance"], ["--sections", "context", "--sections", "instance"],
])
def test_job_evidence_command_reads_exact_sections(tmp_path, monkeypatch, args):
    config = tmp_path / "config.json"
    config.write_text(json.dumps({
        "default_region": REGION, "state_dir": str(tmp_path / "state"),
        "auth": {"provider": "access_key", "access_id": "test-id", "secret_access_key": "test-key",
                 "endpoint": "https://service.cn-hangzhou.maxcompute.aliyun.com/api"},
    }))
    requests = Mock(side_effect=[
        {"data": {**TARGET, "region": REGION, "signature": "s01"}, "requestId": "job"},
        {"data": "SQL", "requestId": "parser"},
        {"data": {"projectName": "demo", "id": "job01", "regionId": REGION, "status": "Success",
                  "startTime": 1, "endTime": 5}, "requestId": "instance"},
    ])
    monkeypatch.setattr(OperationSources, "read", requests)
    output = StringIO()
    code = run(["--config", str(config), "job", "evidence", "--project", "demo", "--instance", "job01",
                *args, "--json"], cwd=tmp_path, stdout=output)
    assert code == 0, output.getvalue()
    result = json.loads(output.getvalue())["data"]
    assert result["sectionStatus"] == {"context": "available", "instance": "available"}
    assert result["sections"]["instance"]["data"]["instance"]["wallClockMs"] == 4
    assert result["sections"]["context"]["data"]["context"]["signature"] == "s01"
    assert result["coverage"]["complete"] and requests.call_count == 3


@pytest.mark.parametrize("response", [
    {"unexpected": "format"}, {"errorMsg": "unknown error"}, {"httpCode": 404, "errorCode": "NoSuchAction"},
    {"data": None, "success": False}, {"data": None, "httpCode": 403},
    {"data": "", "errorCode": "PERMISSION_DENIED"},
])
def test_malformed_or_rejected_parser_envelopes_are_not_availability_signals(backend, response):
    api = OperationSources(backend)
    api.read = Mock(return_value={**response, "requestId": "parser"})
    with pytest.raises(BackendConnectionError) as error:
        read(backend, api, ["instance"])
    assert error.value.context == PARSER
    api.read.assert_called_once()


@pytest.mark.parametrize("code,expected", [("OBJECT_NOT_EXIST", FeatureUnavailableError),
                                           ("NoSuchAction", NotFoundError)])
def test_logview_http_404_only_recovers_missing_instance(backend, code, expected):
    api = OperationSources(backend)
    api.read = Mock(side_effect=NotFoundError("missing", context={"httpStatus": 404, "sourceCode": code,
                                                                 "requestId": "parser"}))
    with pytest.raises(expected) as error:
        read(backend, api, ["timeline"])
    assert error.value.context["requestId"] == "parser"
    assert error.value.context["sourceCode"] == ("LOGVIEW_PARSER_UNAVAILABLE" if code == "OBJECT_NOT_EXIST" else code)
    api.read.assert_called_once()
