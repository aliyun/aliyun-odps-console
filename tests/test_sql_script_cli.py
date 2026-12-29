"""Exercise real CLI parsing and PyODPS submission against a local FE."""
import json
import os
import subprocess
import sys
from pathlib import Path
from urllib.parse import urlsplit
from xml.etree import ElementTree

from scripts.release_e2e.services import WireHandler, server


def test_script_write_opt_in_and_single_submission(tmp_path):
    tasks = []

    class Handler(WireHandler):
        def do_GET(self):
            self.respond({"Code": "NoSuchObject"}, status=404)

        def do_POST(self):
            path = urlsplit(self.path).path
            if path != "/api/projects/demo/instances":
                return self.respond({"Code": "NoSuchObject"}, status=404)
            tasks.append(ElementTree.fromstring(self.read_body()))
            self.respond(b"", status=201, headers=(("Location", f"{path}/script_job"),))

    env = {k: v for k, v in os.environ.items() if not k.startswith(("ALIBABA", "MAXCOMPUTE", "ODPS", "MAXC_"))}
    env.update(PYTHONPATH=str(Path(__file__).resolve().parents[1] / "src"), NO_PROXY="127.0.0.1", HOME=str(tmp_path))
    config = tmp_path / "config.json"
    script = "CREATE TABLE dest (v STRING);\nINSERT OVERWRITE TABLE dest SELECT 'a;b';"

    def invoke(*flags):
        proc = subprocess.run(
            [sys.executable, "-m", "maxc_cli", "--config", str(config), "query", "run", "--stdin",
             "--project", "demo", "--schema", "analytics", "--wait", "0", "--json", *flags],
            input=script, text=True, capture_output=True, env=env, cwd=tmp_path, timeout=20,
        )
        return proc.returncode, json.loads(proc.stdout)

    with server(Handler) as endpoint:
        config.write_text(json.dumps({
            "mode": "internal", "default_region": "cn-shanghai", "default_project": "demo",
            "auth": {"provider": "access_key", "access_id": "fixture-id", "secret_access_key": "fixture-secret",
                     "endpoint": f"{endpoint}/api"},
        }))
        for flag, error in [("--force", "WRITE_OPT_IN_REQUIRED"), ("--allow-write", "WRITE_OPERATION_REQUIRES_FORCE")]:
            code, result = invoke(flag)
            assert code != 0 and result["error"]["code"] == error, result
            assert not tasks
        code, result = invoke("--allow-write", "--force")
        assert result["status"] == "pending", (code, result)
        assert result["metadata"]["job_id"] == "script_job"
    task, = tasks
    assert task.findtext(".//SQL/Query").strip() == script
    settings = json.loads(task.findtext(".//Property[Name='settings']/Value"))
    assert settings["odps.sql.submit.mode"] == "script"
    assert settings["odps.default.schema"] == "analytics"
