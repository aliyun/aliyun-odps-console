"""Exercise the public command and the FE adapter without cloud credentials."""

import hashlib
import json
from io import BytesIO, StringIO
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from maxc_cli import cli
from maxc_cli.app import MaxCApp
from maxc_cli.backends.fe.meta import MetaMixin

pytestmark = pytest.mark.unit
SOURCE = b"raise RuntimeError('MaxC must never execute user code')\n"
DIGEST = hashlib.sha256(SOURCE).hexdigest()
WRITE = ["--allow-write", "--sha256", DIGEST]


@pytest.fixture
def command(tmp_path, monkeypatch):
    (tmp_path / "mod.py").write_bytes(SOURCE)
    app = MaxCApp.__new__(MaxCApp)
    app.cwd = tmp_path
    app.config = SimpleNamespace(default_project="p", default_schema="s")
    app.backend = MetaMixin()
    client = app.backend.client = Mock()
    app.log = Mock()
    client.exist_function.return_value = client.exist_resource.return_value = False

    def upload(filename, *, type, file_obj, project, schema):
        assert (project, schema) == ("p", "s")
        client.exist_resource.return_value = True
        resource = client.get_resource.return_value
        resource.type.value = type.upper()
        resource.full_resource_name = f"p/schemas/s/resources/{filename}"
        resource.size = len(file_obj.getvalue())
        resource.open.side_effect = lambda mode: BytesIO(file_obj.getvalue())

    def register(name, *, class_type, resources, project, schema):
        assert (project, schema) == ("p", "s")
        client.exist_function.return_value = True
        function = client.get_function.return_value
        function.class_type = class_type
        function._resources = [item.full_resource_name for item in resources]

    client.create_resource.side_effect = upload
    client.create_function.side_effect = register
    factory = Mock(return_value=app)
    monkeypatch.setattr(cli, "MaxCApp", factory)
    monkeypatch.setattr(cli, "_auth_seems_configured", lambda app: True)

    def invoke(*flags, project="p", schema="s", filename="mod.py", entry="mod.Normalize", exit_code=0):
        out = StringIO()
        args = [
            "catalog", "function", "publish", "normalize", "--project", project,
            "--schema", schema, "--class-name", entry, "--file", filename, "--json", *flags,
        ]
        actual = cli.run(args, cwd=tmp_path, stdout=out)
        payload = json.loads(out.getvalue())
        assert actual == exit_code, payload
        if factory.called:
            assert "project_override" not in factory.call_args.kwargs
        return payload.get("error") if actual else payload["data"]

    invoke.config = app.config
    return invoke, client


def test_preflight_create_and_repeat(command):
    invoke, client = command
    assert invoke("--dry-run") == {
        "name": "normalize", "project": "p", "schema": "s", "class_name": "mod.Normalize",
        "resource": "mod.py", "sha256": DIGEST, "size": len(SOURCE), "dry_run": True,
        "observed": "absent", "result": "would_create",
    }
    client.create_resource.assert_not_called()
    client.create_function.assert_not_called()
    assert invoke(*WRITE)["result"] == "registered"
    assert invoke(*WRITE)["result"] == "already_registered"
    client.create_resource.assert_called_once()
    client.create_function.assert_called_once()


@pytest.mark.parametrize("flags, options, expected", [
    ([], {}, "WRITE_OPT_IN_REQUIRED"),
    (["--sha256", DIGEST], {}, "WRITE_OPT_IN_REQUIRED"),
    (["--allow-write"], {}, "VALIDATION_ERROR"),
    (["--allow-write", "--sha256", ""], {}, "VALIDATION_ERROR"),
    (["--dry-run", *WRITE], {}, "VALIDATION_ERROR"),
    (WRITE, {"project": "other"}, "VALIDATION_ERROR"),
    (WRITE, {"schema": "other"}, "VALIDATION_ERROR"),
    (WRITE, {"filename": "../mod.py"}, "VALIDATION_ERROR"),
    (WRITE, {"entry": "other.Normalize"}, "VALIDATION_ERROR"),
    (["--allow-write", "--sha256", "a" * 64], {}, "UDF_SOURCE_CHANGED"),
])
def test_guard_before_remote_access(command, flags, options, expected):
    invoke, client = command
    result = invoke(*flags, **options, exit_code=2 if expected == "WRITE_OPT_IN_REQUIRED" else 1)
    assert result["code"] == expected
    assert not client.mock_calls


def test_reject_link(command, tmp_path):
    invoke, client = command
    (tmp_path / "other.py").symlink_to(tmp_path / "mod.py")
    assert invoke(*WRITE, filename="other.py", entry="other.F", exit_code=1)["code"] == "VALIDATION_ERROR"
    assert not client.mock_calls


def test_jar_registration(command, tmp_path):
    invoke, client = command
    (tmp_path / "udf-1.jar").write_bytes(SOURCE)
    receipt = invoke(*WRITE, filename="udf-1.jar", entry="example.Normalize")
    assert receipt["result"] == "registered"
    assert client.create_resource.call_args.kwargs["type"] == "jar"
    assert client.create_function.call_args.kwargs["class_type"] == "example.Normalize"


@pytest.mark.parametrize("different", ["content", "resource_list", "foreign", "class", "missing_resource"])
def test_never_replace_an_existing_object(command, different):
    invoke, client = command
    invoke(*WRITE)
    if different == "content":
        client.get_resource.return_value.open.side_effect = lambda mode: BytesIO(b"x" * len(SOURCE))
    elif different == "resource_list":
        client.get_function.return_value._resources.append("other")
    elif different == "foreign":
        client.get_function.return_value._resources = ["other/schemas/s/resources/mod.py"]
    elif different == "class":
        client.get_function.return_value.class_type = "mod.Other"
    else:
        client.exist_resource.return_value = False
    for flags in (["--dry-run"], WRITE):
        assert invoke(*flags, exit_code=1)["code"] == "UDF_TARGET_CONFLICT"
    client.create_resource.assert_called_once()
    client.create_function.assert_called_once()


@pytest.mark.parametrize("operation, observed", [("create_resource", "uploaded"), ("create_function", "registered")])
def test_lost_response_stops_after_readback(command, operation, observed):
    invoke, client = command
    original = getattr(client, operation).side_effect

    def lost(*args, **kwargs):
        original(*args, **kwargs)
        exc = TimeoutError("secret credential https://bad.test/signed")
        exc.code = "ODPS-0410051"
        exc.request_id = "test-id"
        raise exc

    getattr(client, operation).side_effect = lost
    error = invoke(*WRITE, exit_code=1)
    assert error["code"] == "UDF_PUBLISH_UNVERIFIED"
    assert error["context"]["observed"] == observed
    assert error["context"]["upstream"] == {"code": "ODPS-0410051", "request_id": "test-id"}
    assert "secret" not in json.dumps(error)
    assert error["recoverable"] is False
    if observed == "uploaded":
        client.create_function.assert_not_called()
        assert invoke("--dry-run")["result"] == "would_register"
        assert invoke(*WRITE)["result"] == "registered"
    client.create_resource.assert_called_once()
    client.create_function.assert_called_once()


def test_read_denied_is_not_absence(command):
    invoke, client = command
    client.exist_resource.side_effect = PermissionError("secret")
    error = invoke(*WRITE, exit_code=1)
    assert error["code"] == "UDF_PREFLIGHT_FAILED"
    assert "secret" not in json.dumps(error)
    client.create_resource.assert_not_called()
    client.create_function.assert_not_called()


def test_manifest_identifies_both_writes_as_conditional():
    manifest = cli._command_manifest(cli.build_parser())
    command = next(c for c in manifest["commands"] if c["command"] == "catalog.function.publish")
    assert command["effect"] == "remote_write"
    creates = [e for e in command["effects"] if e["scope"] == "remote" and e["kind"] == "create"]
    assert {e["target"] for e in creates} == {"maxcompute_resource", "maxcompute_function"}
    for effect in creates:
        assert effect["when"] == {"arg": "dry_run", "equals": False}
        assert effect["required_flag"] == "--allow-write"
        assert effect["confirmation"] == "--sha256"

def test_bare_reference_does_not_resolve_foreign_resource_objects(command):
    invoke, client = command
    invoke(*WRITE)
    client.get_function.return_value._resources = ["mod.py"]
    assert invoke(*WRITE)["result"] == "already_registered"
    client.create_function.assert_called_once()

@pytest.mark.parametrize("schema, reference, accepted", [
    ("default", "p/resources/mod.py", True),
    ("default", "other/resources/mod.py", False),
    ("default", "p/schemas/s/resources/mod.py", False),
    ("s", "p/resources/mod.py", False),
])
def test_only_default_accepts_its_own_project_short_reference(command, schema, reference, accepted):
    invoke, client = command
    invoke.config.default_schema = schema
    client.exist_function.return_value = client.exist_resource.return_value = True
    resource = client.get_resource.return_value
    resource.type.value = "PY"
    resource.full_resource_name = f"p/schemas/{schema}/resources/mod.py"
    resource.size = len(SOURCE)
    resource.open.side_effect = lambda mode: BytesIO(SOURCE)
    client.get_function.return_value._resources = [reference]
    client.get_function.return_value.class_type = "mod.Normalize"
    if accepted:
        assert invoke(*WRITE, schema=schema)["result"] == "already_registered"
    else:
        assert invoke(*WRITE, schema=schema, exit_code=1)["code"] == "UDF_TARGET_CONFLICT"
    client.create_function.assert_not_called()
    client.create_resource.assert_not_called()
