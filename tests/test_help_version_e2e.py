"""Black-box guard: argparse-eager flags reach the parser the user typed at.

Spawned as actual subprocesses (`python -m maxc_cli ...`) so these tests
also catch regressions that in-process tests miss: broken console_scripts
entry, import errors at startup, module-level side effects.

The motivating regression: a `_hoist_global_flags` change pushed `-h` to the
front of argv, which made `maxc query run -h` print the TOP-LEVEL help instead
of the `query` subparser's help. The bug shipped because the only test was
a unit test that asserted the wrong post-hoist argv shape.
"""
from __future__ import annotations

import json
import subprocess
import sys

import pytest

from maxc_cli import __version__
from maxc_cli.cli import _command_manifest, build_parser

pytestmark = pytest.mark.e2e


def _maxc_argv() -> list[str]:
    # `python -m maxc_cli` avoids depending on PATH resolution of the
    # `maxc` console script, so the test works in any environment where
    # maxc_cli is importable (which is already a prerequisite for the
    # rest of the test suite).
    return [sys.executable, "-m", "maxc_cli"]


def _run(argv: list[str], timeout: float = 15.0) -> subprocess.CompletedProcess:
    return subprocess.run(
        [*_maxc_argv(), *argv],
        capture_output=True,
        text=True,
        timeout=timeout,
    )


# Each row: (argv, must_appear_in_stdout, must_NOT_appear_in_stdout).
# `must_not` is the critical half — it catches the case where every help
# request silently degrades to top-level help.
_TOPLEVEL_COMMAND_MARKER = "  storage               Inspect and manage storage"


@pytest.mark.parametrize(
    "argv, must_contain, must_not_contain",
    [
        # Top-level help (sanity — must show the command list).
        (["-h"],     ["Commands:", _TOPLEVEL_COMMAND_MARKER], []),
        (["--help"], ["Commands:", _TOPLEVEL_COMMAND_MARKER, "--config", "MAXC_CONFIG"], []),
        # 1-deep subparser help: must show the subcommand's own usage line,
        # must NOT degrade to the top-level command list.
        (["query", "run", "-h"],     ["maxc query run"], [_TOPLEVEL_COMMAND_MARKER]),
        (["query", "run", "--help"], ["maxc query run"], [_TOPLEVEL_COMMAND_MARKER]),
        # 2-deep nested (agent subcommands).
        (["agent", "skill", "-h"],
         ["maxc agent skill", "Install SKILL", "Compare an installed SKILL"],
         [_TOPLEVEL_COMMAND_MARKER]),
        # Three-level command with its own flags and help.
        (["agent", "skill", "install", "-h"],
         ["maxc agent skill install", "Target platform"],
         [_TOPLEVEL_COMMAND_MARKER]),
        # Leaf with distinctive flags — proves it's really the leaf's help.
        (["auth", "login", "--help"],
         ["maxc auth login", "--access-id"],
         [_TOPLEVEL_COMMAND_MARKER]),
        (["catalog", "table", "describe", "-h"],
         ["maxc catalog table describe", "--schema"],
         [_TOPLEVEL_COMMAND_MARKER]),
        (["catalog", "function", "list", "--help"],
         ["maxc catalog function list", "--prefix", "--cursor"],
         [_TOPLEVEL_COMMAND_MARKER]),
        (["catalog", "function", "describe", "--help"],
         ["maxc catalog function describe", "function_name", "--schema"],
         [_TOPLEVEL_COMMAND_MARKER]),
        (["catalog", "function", "publish", "--help"],
         ["maxc catalog function publish", "--class-name", "--file", "--sha256", "--dry-run", "--allow-write"],
         [_TOPLEVEL_COMMAND_MARKER]),
        (["catalog", "cache", "status", "--help"],
         ["maxc catalog cache status", "--build-id", "--schema"],
         [_TOPLEVEL_COMMAND_MARKER]),
        (["job", "diagnose", "--help"],
         ["maxc job diagnose", "--stream", "MCP Gateway", "MaxAgent Credits"],
         ["--mcp", _TOPLEVEL_COMMAND_MARKER]),
        # Other hoistable globals MUST NOT redirect --help.
        (["--format", "json", "query", "--help"],
         ["maxc query"],
         [_TOPLEVEL_COMMAND_MARKER]),
        # --help after a positional value (post-SQL) must still reach the
        # subparser — regression check for any future "hoist --help after
        # positional" attempt.
        (["query","run", "SELECT 1", "-h"],
         ["maxc query"],
         [_TOPLEVEL_COMMAND_MARKER]),
    ],
    ids=[
        "top -h",
        "top --help",
        "query -h",
        "query --help",
        "agent skill info -h (nested)",
        "agent skill info install -h (deep nested)",
        "auth login --help (leaf with --access-id)",
        "catalog table describe -h (leaf with --schema)",
        "catalog function list --help (bounded discovery)",
        "catalog function describe --help (explicit scope)",
        "catalog function publish --help (digest-bound creation)",
        "catalog cache status --help (nested build lookup)",
        "job diagnose --help (live JSONL)",
        "--format json query --help (hoist coexists)",
        "query SQL -h (help after positional)",
    ],
)
def test_help_reaches_correct_parser(
    argv: list[str],
    must_contain: list[str],
    must_not_contain: list[str],
) -> None:
    result = _run(argv)
    assert result.returncode == 0, (
        f"argv={argv!r} exited {result.returncode}\nstderr:\n{result.stderr}"
    )
    out = result.stdout
    for needle in must_contain:
        assert needle in out, (
            f"argv={argv!r}: expected {needle!r} in help output, got:\n{out}"
        )
    for needle in must_not_contain:
        assert needle not in out, (
            f"argv={argv!r}: help silently degraded — found top-level marker "
            f"{needle!r} in:\n{out}"
        )


def test_managed_telemetry_worker_is_removed() -> None:
    assert _run(["telemetry", "worker", "--json"]).returncode == 2
    manifest = _command_manifest(build_parser())
    assert all(command["command"] != "telemetry.worker" for command in manifest["commands"])
    assert "managed_command_usage" not in {flow["id"] for flow in manifest["implicit_flows"]}


def test_replaced_cache_and_metrics_paths_are_removed() -> None:
    for argv in (["cache", "status"], ["meta", "cache", "build-status"], ["metrics", "query"]):
        assert _run([*argv, "--help"]).returncode == 2
    manifest = _command_manifest(build_parser())
    commands = {item["command"] for item in manifest["commands"]}
    assert not any(command.startswith(("cache.", "metrics.")) for command in commands)
    assert "meta.cache.build-status" not in commands


@pytest.mark.parametrize(
    "argv",
    [
        ["-v"],
        ["--version"],
        # --version is hoisted on purpose (only the top parser defines it).
        # These prove the hoist for version still works after the -h/--help
        # hoist was removed.
        ["query","run", "-v"],
        ["query","run", "--version"],
        ["agent", "skill", "info", "install", "--version"],
    ],
    ids=["top -v", "top --version", "query -v (hoisted)",
         "query --version (hoisted)", "deep --version (hoisted)"],
)
def test_version_reaches_top_parser(argv: list[str]) -> None:
    result = _run(argv)
    assert result.returncode == 0, (
        f"argv={argv!r} exited {result.returncode}\nstderr:\n{result.stderr}"
    )
    # argparse writes --version output to stdout in Python 3.4+.
    out = (result.stdout or "") + (result.stderr or "")
    expected = f"maxc {__version__}"
    assert expected in out, (
        f"argv={argv!r}: expected {expected!r}, got stdout={result.stdout!r} "
        f"stderr={result.stderr!r}"
    )


_LIVE_COMMAND_PATHS = [
    command["command"].split(".")
    for command in _command_manifest(build_parser())["commands"]
]


@pytest.mark.parametrize(
    "command_path",
    _LIVE_COMMAND_PATHS,
    ids=[" ".join(path) for path in _LIVE_COMMAND_PATHS],
)
def test_every_live_command_has_reachable_leaf_help(command_path: list[str]) -> None:
    """One black-box discovery check for every command advertised to Agents."""
    result = _run([*command_path, "--help"])

    assert result.returncode == 0, (
        f"command={' '.join(command_path)!r} exited {result.returncode}\n"
        f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
    )
    assert f"maxc {' '.join(command_path)}" in result.stdout
    assert "--config" in result.stdout
    assert "MAXC_CONFIG" in result.stdout
    assert "Traceback" not in result.stdout + result.stderr


def test_query_help_does_not_advertise_rejected_automatic_retry_flags() -> None:
    result = _run(["query","run", "--help"])

    assert result.returncode == 0
    assert "--retry-on" not in result.stdout
    assert "--max-retries" not in result.stdout
    assert "--retry-backoff" not in result.stdout


def test_public_help_does_not_advertise_retired_command_paths() -> None:
    permission = _run(["permission", "can-i", "--help"])
    clear = _run(["semantic", "annotation", "clear", "--help"])

    assert permission.returncode == 0
    assert "maxc permission can-i" in permission.stdout
    assert "maxc auth can-i" not in permission.stdout
    assert clear.returncode == 0
    assert "meta semantic clear" not in clear.stdout


@pytest.mark.parametrize(
    "legacy, current",
    [
        (["query", "SELECT", "1"], "query run"),
        (["query", "--stdin"], "query run"),
        (["query", "--file=fixture.sql"], "query run"),
        (["auth", "can-i"], "permission can-i"),
        (["job", "submit"], "query submit"),
        (["job", "task-detail"], "job task detail"),
        (["job", "task-summary"], "job task summary"),
        (["meta", "describe"], "catalog table describe"),
        (["meta", "freshness"], "catalog table freshness"),
        (["meta", "latest-partition"], "catalog partition latest"),
        (["meta", "list-schemas"], "catalog schema list"),
        (["meta", "list-tables"], "catalog table list"),
        (["meta", "partitions"], "catalog partition list"),
        (["meta", "search"], "catalog table search"),
        (["meta", "search-columns"], "catalog column search"),
    ],
)
def test_legacy_high_usage_entry_points_reach_current_leaf_help(legacy: list[str], current: str) -> None:
    # Put a global value before the command and an output flag after it.
    # The value must never be interpreted as the command to rewrite.
    result = _run(["--config", "query", *legacy, "--help", "--json"])
    assert result.returncode == 0
    assert f"maxc {current}" in result.stdout


@pytest.mark.parametrize("mode", [[], ["--mode", "run"]])
def test_legacy_query_requires_the_current_write_opt_in(mode: list[str]) -> None:
    result = _run(["query", "DROP TABLE fixture", *mode, "--force", "--json"])
    envelope = json.loads(result.stdout)
    assert result.returncode == 2
    assert envelope["command"] == "query"
    assert envelope["error"]["code"] == "WRITE_OPT_IN_REQUIRED"


def test_legacy_job_submit_requires_the_current_write_opt_in() -> None:
    result = _run(["job", "submit", "DROP TABLE fixture", "--force", "--json"])
    envelope = json.loads(result.stdout)
    assert result.returncode == 2
    assert envelope["command"] == "job submit"
    assert envelope["error"]["code"] == "WRITE_OPT_IN_REQUIRED"


def test_publish_requires_write_opt_in_before_loading_credentials():
    result = _run([
        "catalog", "function", "publish", "normalize", "--project", "p", "--schema", "default",
        "--class-name", "mod.Normalize", "--file", "mod.py", "--sha256", "a" * 64, "--json",
    ])
    assert result.returncode == 2
    assert json.loads(result.stdout)["error"]["code"] == "WRITE_OPT_IN_REQUIRED"
