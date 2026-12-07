"""Verify global flags are hoisted to the front before argparse sees them."""
import pytest

from maxc_cli.cli import _hoist_global_flags, build_parser


@pytest.mark.parametrize(
    "raw, expected",
    [
        # 0-arity flags appended after the subcommand
        (["query", "run", "select 1", "--json"], ["--json", "query", "run", "select 1"]),
        # Already at the front — no change
        (["--json", "query", "run", "select 1"], ["--json", "query", "run", "select 1"]),
        # 1-arity --format with value as next arg
        (["query", "run", "x", "--format", "csv"], ["--format", "csv", "query", "run", "x"]),
        # 1-arity --format with =VALUE form
        (["query", "run", "x", "--format=csv"], ["--format=csv", "query", "run", "x"]),
        # 1-arity -f shortcut
        (["query", "run", "x", "-f", "csv"], ["-f", "csv", "query", "run", "x"]),
        (["query", "run", "x", "-f=csv"], ["-f=csv", "query", "run", "x"]),
        # 1-arity --config
        (["query", "run", "x", "--config", "/tmp/a.yaml"], ["--config", "/tmp/a.yaml", "query", "run", "x"]),
        (["query", "run", "x", "--config=/tmp/a.yaml"], ["--config=/tmp/a.yaml", "query", "run", "x"]),
        # 1-arity observability identity
        (["query", "run", "x", "--user-agent", "AlibabaCloud-Agent-Skills/demo/abc"],
         ["--user-agent", "AlibabaCloud-Agent-Skills/demo/abc", "query", "run", "x"]),
        # POSIX terminator stops hoist
        (["query", "run", "select 1", "--", "--json"], ["query", "run", "select 1", "--", "--json"]),
        # Flag literal inside a positional-argument string never reaches argv
        # (the shell already separated quoted tokens); we only need to verify
        # _hoist treats argv[1] = "select '--json'" as a value, not a flag.
        (["query", "run", "select '--json'"], ["query", "run", "select '--json'"]),
        # Multiple supported global flags + subgroup
        (["catalog", "table", "describe", "t", "--json", "-f", "json"], ["--json", "-f", "json", "catalog", "table", "describe", "t"]),
        # No arguments
        ([], []),
        # --version is hoisted (only the top-level parser defines it)
        (["--version"], ["--version"]),
        (["query", "run", "x", "-v"], ["-v", "query", "run", "x"]),
        # -h/--help is NOT hoisted — every subparser auto-registers its own,
        # so `maxc query -h` must reach the query subparser, not the root.
        (["query", "run", "x", "--help"], ["query", "run", "x", "--help"]),
        (["query", "run", "x", "-h"], ["query", "run", "x", "-h"]),
        (["agent", "skill", "install", "-h"], ["agent", "skill", "install", "-h"]),
    ],
)
def test_hoist_matrix(raw, expected):
    assert _hoist_global_flags(raw) == expected


def test_hoist_handles_unknown_global_flag_as_passthrough():
    """Unknown flags must be left alone — they're either subcommand flags
    (e.g., --project on `query`) or genuine typos (argparse will reject)."""
    assert _hoist_global_flags(["query", "run", "x", "--project", "p"]) == ["query", "run", "x", "--project", "p"]


@pytest.mark.parametrize(
    "argv",
    [
        ["--fo", "json", "agent", "manifest"],
        ["query", "run", "SELECT 1", "--pro", "demo"],
        ["agent", "doctor", "--on"],
    ],
)
def test_parser_rejects_ambiguous_long_option_abbreviations(argv):
    """Agent command lines must fail on typos instead of changing meaning."""
    with pytest.raises(SystemExit) as exc_info:
        build_parser().parse_args(argv)
    assert exc_info.value.code == 2
