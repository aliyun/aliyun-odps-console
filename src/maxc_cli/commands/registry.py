"""Registry command registration and handlers."""

from __future__ import annotations

import argparse
from typing import TYPE_CHECKING

from ..presentation.help_format import AliyunStyleFormatter
from ..runtime.invocation import current_cli_entry_point
from .samples import SAMPLES

if TYPE_CHECKING:
    pass


_CONFIG_ENV = "MAXC_CONFIG"
_CONFIG_HELP = f"Path to a config file (overrides the {_CONFIG_ENV} environment variable)"


def _make_parser(parent_subparsers, name, command_path, **kw):
    """Wrap add_parser so every parser gets aliyun-style formatting."""
    kw.setdefault("formatter_class", AliyunStyleFormatter)
    kw.setdefault("allow_abbrev", False)
    parser = parent_subparsers.add_parser(name, **kw)
    # List the global option in subcommand help without resetting a hoisted value.
    parser.add_argument("--config", default=argparse.SUPPRESS, help=_CONFIG_HELP)
    parser.add_argument("--allow-write", action="store_true", default=argparse.SUPPRESS,
                        help="Opt in to business writes; existing confirmations still apply")
    return parser


def _add_required_subparsers(
    parser: argparse.ArgumentParser,
    *,
    dest: str,
):
    """Backport-required subparsers for Python 3.6."""
    subparsers = parser.add_subparsers(dest=dest)
    subparsers.required = True
    return subparsers


def positive_int(value: str) -> int:
    """argparse type validator: int > 0.

    Rejects negatives and zero so callers don't silently accept
    e.g. `--limit -5` (PyODPS would either error obscurely or return
    garbage). Raising ArgumentTypeError makes argparse exit 2 with a
    clean message, matching `--limit foo` behavior.
    """
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        raise argparse.ArgumentTypeError(
            f"{value!r} is not a valid integer; must be a positive integer (>= 1)."
        )
    if parsed < 1:
        raise argparse.ArgumentTypeError(
            f"{value!r} must be a positive integer (>= 1); got {parsed}."
        )
    return parsed


def nonneg_int(value: str) -> int:
    """argparse type validator: int >= 0 (counters that allow zero)."""
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        raise argparse.ArgumentTypeError(
            f"{value!r} is not a valid integer; must be a non-negative integer (>= 0)."
        )
    if parsed < 0:
        raise argparse.ArgumentTypeError(
            f"{value!r} must be a non-negative integer (>= 0); got {parsed}."
        )
    return parsed


def bounded_int(min_value: int, max_value: int):
    """Build an argparse type validator that enforces an inclusive range."""
    def _check(value: str) -> int:
        try:
            parsed = int(value)
        except (TypeError, ValueError):
            raise argparse.ArgumentTypeError(
                f"{value!r} is not a valid integer; must be between {min_value} and {max_value}."
            )
        if parsed < min_value or parsed > max_value:
            raise argparse.ArgumentTypeError(
                f"{value!r} must be between {min_value} and {max_value}; got {parsed}."
            )
        return parsed
    return _check


def _user_agent_value(value: str) -> str:
    """Validate a caller-supplied User-Agent token before any network use."""
    normalized = value.strip()
    if not normalized:
        raise argparse.ArgumentTypeError("--user-agent cannot be empty.")
    if len(normalized) > 256:
        raise argparse.ArgumentTypeError("--user-agent must be at most 256 characters.")
    if any(ord(char) < 0x20 or ord(char) > 0x7E for char in normalized):
        raise argparse.ArgumentTypeError(
            "--user-agent must contain visible ASCII characters only."
        )
    return normalized


def _epilog_for(command_path: str) -> str | None:
    sample = SAMPLES.get(command_path)
    if sample is None:
        return None
    cli_name = current_cli_entry_point()
    if cli_name != "maxc":
        sample = sample.replace("maxc ", f"{cli_name} ")
    return "Sample:\n  " + sample.replace("\n", "\n  ")


def _csv_arg_list(value: str | None) -> list[str]:
    return [item.strip() for item in (value or "").split(",") if item.strip()]


_SENSITIVE_ARG_FLAGS = frozenset({
    "--access-id",
    "--access-key-id",
    "--access-key-secret",
    "--login-continuation",
    "--oauth-continuation",
    "--secret-access-key",
    "--security-token",
    "--process-command",
    "--logview-url",
})


_SENSITIVE_ARG_NAME_FRAGMENTS = (
    "credential",
    "password",
    "passwd",
    "process-command",
    "process_command",
    "secret",
    "token",
)


def _is_sensitive_arg_flag(flag: str) -> bool:
    """Return whether an option name denotes a credential-bearing value.

    The explicit set covers MaxC's current auth flags. The conservative name
    heuristic also protects JSON argument errors for unknown future/provider
    flags such as ``--password`` or ``--refresh-token``.
    """
    normalized = flag.lower()
    return normalized in _SENSITIVE_ARG_FLAGS or any(
        fragment in normalized for fragment in _SENSITIVE_ARG_NAME_FRAGMENTS
    )


def _command_name(args: argparse.Namespace) -> str:
    resolved = getattr(args, "resolved_command", None)
    if resolved:
        return resolved
    if not getattr(args, "command_group", None):
        return ""
    parts = [args.command_group]
    for attr in (
        "job_command",
        "meta_command",
        "semantic_command",
        "session_command",
        "data_command",
        "auth_command",
        "agent_command",
        "agent_skill_command",
        "skill_command",
        "knowledge_command",
        "mcp_command",
    ):
        value = getattr(args, attr, None)
        if value:
            parts.append(value)
    return ".".join(parts)
