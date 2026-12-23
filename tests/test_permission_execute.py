"""The generic permission command must never reach the SQL task runner."""
import io
import json
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from maxc_cli import cli
from maxc_cli.backends.fe.security import execute_security_operation
from maxc_cli.workflows.resources import native_security

pytestmark = pytest.mark.unit

ARGS = ["permission", "execute", "--project", "example", "--command"]
COMMAND = "ADD TABLE orders TO PACKAGE share_pkg"


def process(tmp_path, *args):
    root = Path(__file__).resolve().parents[1]
    return subprocess.run(
        [sys.executable, "-m", "maxc_cli", *args], cwd=tmp_path, text=True, capture_output=True,
        env={**os.environ, "PYTHONPATH": str(root / "src"), "HOME": str(tmp_path)},
    )


def test_command_discovery_and_write_opt_in(tmp_path):
    help_result = process(tmp_path, "permission", "execute", "--help")
    assert help_result.returncode == 0
    assert all(flag in help_result.stdout for flag in ("--command", "--project", "--allow-write"))
    assert "Repeatable" not in help_result.stdout
    result = process(tmp_path, *ARGS, COMMAND, "--json")
    assert result.returncode == 2
    assert json.loads(result.stdout)["error"]["code"] == "WRITE_OPT_IN_REQUIRED"
    assert process(tmp_path, *ARGS, COMMAND, "--force", "--json").returncode == 2
    result = process(tmp_path, "agent", "manifest", "--command", "permission.execute", "--json")
    assert result.returncode == 0
    entry = json.loads(result.stdout)["data"]["commands"][0]
    assert entry["effect"] == "remote_write"
    for flag in ("--project", "--command"):
        arg = next(a for a in entry["arguments"] if flag in a.get("flags", []))
        assert arg["required"] and not arg["multiple"]
    effects = entry["effects"]
    assert any(effect.get("required_flag") == "--allow-write" and not effect["agent_allowed"]
               and effect["kind"] == "data_mutation" for effect in effects)


@pytest.mark.parametrize("text", [
    "CREATE PACKAGE share_pkg", COMMAND, "ALLOW PROJECT dst TO INSTALL PACKAGE share_pkg",
    "GRANT Select ON TABLE orders TO ROLE readers", "SHOW GRANTS FOR `RAM$tenant:user`",
    "SET LABEL 2 TO TABLE orders(id)", "LIST ROLES",
])
def test_execute_uses_only_the_project_security_api(monkeypatch, tmp_path, text):
    client = Mock()
    project = client.get_project.return_value
    project.AuthQueryInstance = type("AuthQueryInstance", (), {})
    pending = project.AuthQueryInstance()
    pending.wait_for_success = Mock(return_value="OK")
    project.run_security_query.return_value = pending
    app = SimpleNamespace(log=Mock(), backend=SimpleNamespace(
        native_security=lambda *a, **kw: execute_security_operation(client, *a, **kw)))
    app.native_security = lambda *a, **kw: native_security(app, *a, **kw)
    monkeypatch.setattr(cli, "MaxCApp", lambda **kwargs: app)
    stdout = io.StringIO()
    assert cli.run([*ARGS, text + ";", "--allow-write", "--json"], cwd=tmp_path, stdout=stdout,
                   _auto_login_done=True) == 0
    payload = json.loads(stdout.getvalue())
    assert payload["command"] == "permission execute" and payload["data"]["result"] == "OK"
    assert text not in stdout.getvalue() and text not in str(app.log.mock_calls)
    client.get_project.assert_called_once_with("example")
    project.run_security_query.assert_called_once_with(text, schema=None, output_json=False)
    pending.wait_for_success.assert_called_once_with()
    client.run_sql.assert_not_called()


@pytest.mark.parametrize("text", ["", "  ", ";", COMMAND + ";;", COMMAND + "; DROP ROLE other",
                                  "SELECT 1", "USE PACKAGE demo", "CREATE TABLE t (x STRING)",
                                  "DROP ROLE r -- hidden", "GRANT /* comment */", "SHOW ROLES\x00"])
def test_invalid_command_does_not_enter_backend(monkeypatch, tmp_path, text):
    app = Mock()
    monkeypatch.setattr(cli, "MaxCApp", lambda **kwargs: app)
    stdout = io.StringIO()
    assert cli.run([*ARGS, text, "--allow-write", "--json"], cwd=tmp_path,
                   stdout=stdout, _auto_login_done=True) == 1
    assert json.loads(stdout.getvalue())["error"]["code"] == "VALIDATION_ERROR"
    app.native_security.assert_not_called()


@pytest.mark.parametrize("extra", [["--command", "LIST ROLES"], ["--project", "other"]])
def test_ambiguous_targets_are_rejected_before_initialization(monkeypatch, extra):
    monkeypatch.setattr(cli, "MaxCApp", lambda **kwargs: pytest.fail("unexpected backend"))
    assert cli.run([*ARGS, COMMAND, *extra, "--allow-write", "--json"], stdout=io.StringIO()) == 2
