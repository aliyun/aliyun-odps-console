"""Agent command registration and handlers."""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import TYPE_CHECKING, TextIO

from ..commands.registry import _add_required_subparsers, _make_parser
from ..exceptions import ValidationError
from ..models import AgentHints, Envelope
from ..presentation.manifest import _command_manifest
from ..presentation.results import _emit_envelope
from ..runtime.invocation import current_cli_entry_point
from ..workflows import skill_platforms as agent_platforms

if TYPE_CHECKING:
    from ..app import MaxCApp


def register(subparsers, parser):
    agent_parser = _make_parser(subparsers, "agent", "agent", help="Agent helper commands")
    agent_subparsers = _add_required_subparsers(agent_parser, dest="agent_command")

    agent_context = _make_parser(
        agent_subparsers,
        "context",
        "agent.context",
        help="Inspect local authentication and runtime readiness",
    )
    agent_context.add_argument("--json", action="store_true", help="Output as JSON envelope")
    agent_context.set_defaults(handler=_handle_agent_context)

    agent_doctor = _make_parser(
        agent_subparsers,
        "doctor",
        "agent.doctor",
        help="Check local readiness and optionally verify the live backend",
    )
    agent_doctor.add_argument(
        "--online",
        action="store_true",
        help="Verify credentials and backend reachability with a live identity request",
    )
    agent_doctor.add_argument("--json", action="store_true", help="Output as JSON envelope")
    agent_doctor.set_defaults(handler=_handle_agent_doctor)

    agent_manifest = _make_parser(
        agent_subparsers,
        "manifest",
        "agent.manifest",
        help="Describe the live command, argument, output, and side-effect surface",
    )
    agent_manifest.add_argument(
        "--command", dest="manifest_command", metavar="COMMAND",
        help="Show one exact command (e.g. job.result or 'job result')",
    )
    agent_manifest.add_argument("--json", action="store_true", help="Output as JSON envelope")
    agent_manifest.set_defaults(handler=_handle_agent_manifest, manifest_parser=parser)

    agent_skill = _make_parser(agent_subparsers, "skill", "agent.skill", help="Show SKILL.md path and metadata")
    agent_skill.add_argument("--json", action="store_true", help="Output as JSON envelope")
    agent_skill.set_defaults(handler=_handle_agent_skill)

    # New six-verb `agent skill {install,update,uninstall,list,diff,path}` block.
    # NOT marked required=True — bare `agent skill --json` keeps falling through
    # to `_handle_agent_skill` above (legacy single-skill envelope). PR #2 will
    # remove the legacy form once SKILL-side migration is done.
    _platform_names = [p.name for p in agent_platforms.REGISTRY]
    _invocation_choices = list(agent_platforms.INVOCATIONS.keys())
    _platform_help = f"Target platform: {', '.join(_platform_names)}"
    _install_invocation_help = (
        f"CLI form in the Skill: {', '.join(_invocation_choices)} "
        "(default: auto-detect)"
    )
    _update_invocation_help = (
        f"Override the installed CLI form with: {', '.join(_invocation_choices)} "
        "(default: preserve each installed Skill's form)"
    )
    agent_skill_sub = agent_skill.add_subparsers(dest="agent_skill_command")

    _ask_install = _make_parser(
        agent_skill_sub, "install", "agent.skill.install",
        help="Install SKILL into the target agent platform's skills directory",
    )
    _ask_install.add_argument(
        "platform",
        nargs="?",
        default="claude-code",
        choices=_platform_names,
        help=f"{_platform_help} (default: claude-code)",
    )
    _ask_install.add_argument("--invocation", default=None, choices=_invocation_choices,
                              help=_install_invocation_help)
    _ask_install.add_argument("--dir", dest="dir_override", default=None,
                              help="Override install directory (skip standard platform path)")
    _ask_install.add_argument("--force", action="store_true",
                              help="Overwrite existing files even when version marker matches")
    _ask_install.add_argument("--json", action="store_true", help="Output as JSON envelope")
    _ask_install.set_defaults(handler=_handle_agent_skill_install)

    _ask_update = _make_parser(
        agent_skill_sub, "update", "agent.skill.update",
        help="Refresh an installed SKILL (re-copy files; bypasses version-marker idempotency)",
    )
    _ask_update.add_argument("platform", nargs="?", default=None, choices=_platform_names,
                             help=f"{_platform_help} (omit with --all)")
    _ask_update.add_argument("--all", dest="all_platforms", action="store_true",
                             help="Update every currently-installed platform")
    _ask_update.add_argument("--invocation", default=None, choices=_invocation_choices,
                             help=_update_invocation_help)
    _ask_update.add_argument("--dir", dest="dir_override", default=None,
                             help="Override install directory (single-platform mode only)")
    _ask_update.add_argument("--json", action="store_true", help="Output as JSON envelope")
    _ask_update.set_defaults(handler=_handle_agent_skill_update)

    _ask_uninstall = _make_parser(
        agent_skill_sub, "uninstall", "agent.skill.uninstall",
        help="Remove the installed SKILL directory for a platform",
    )
    _ask_uninstall.add_argument("platform", choices=_platform_names, help=_platform_help)
    _ask_uninstall.add_argument("--dir", dest="dir_override", default=None,
                                help="Override install directory (uninstall a non-standard location)")
    _ask_uninstall.add_argument("--force", action="store_true", help="Confirm removal of the marked MaxC Skill directory")
    _ask_uninstall.add_argument("--json", action="store_true", help="Output as JSON envelope")
    _ask_uninstall.set_defaults(handler=_handle_agent_skill_uninstall)

    _ask_list = _make_parser(
        agent_skill_sub, "list", "agent.skill.list",
        help="List platforms that currently have a SKILL installed (standard paths only)",
    )
    _ask_list.add_argument("--json", action="store_true", help="Output as JSON envelope")
    _ask_list.set_defaults(handler=_handle_agent_skill_list)

    _ask_diff = _make_parser(
        agent_skill_sub, "diff", "agent.skill.diff",
        help="Compare an installed SKILL against the wheel-bundled source-of-truth",
    )
    _ask_diff.add_argument("platform", choices=_platform_names, help=_platform_help)
    _ask_diff.add_argument("--unified", action="store_true",
                           help="Include unified-diff text in each `modified` entry (default: kind-only)")
    _ask_diff.add_argument("--dir", dest="dir_override", default=None,
                           help="Override install directory (diff a non-standard install)")
    _ask_diff.add_argument("--json", action="store_true", help="Output as JSON envelope")
    _ask_diff.set_defaults(handler=_handle_agent_skill_diff)

    _ask_path = _make_parser(
        agent_skill_sub, "path", "agent.skill.path",
        help="Print SKILL install path (or --source for the wheel-bundled skills dir)",
    )
    _ask_path.add_argument("platform", nargs="?", default=None, choices=_platform_names,
                           help=f"{_platform_help} (required unless --source is given)")
    _ask_path.add_argument("--dir", dest="dir_override", default=None,
                           help="Override install directory for a non-standard install")
    _ask_path.add_argument("--source", action="store_true",
                           help="Print the wheel-bundled skills dir instead of an install path")
    _ask_path.add_argument("--json", action="store_true", help="Output as JSON envelope")
    _ask_path.set_defaults(handler=_handle_agent_skill_path)


def _handle_agent_context(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    envelope = app.agent_context()
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_agent_doctor(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    envelope = app.agent_doctor(online=args.online)
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_agent_manifest(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    _ = app
    manifest = _command_manifest(args.manifest_parser)
    if args.manifest_command is not None:
        name = ".".join(args.manifest_command.split())
        entries = [entry for entry in manifest["commands"] if entry["command"] == name]
        if not entries:
            raise ValidationError(
                "--command must name an exact command in the live manifest.",
                suggestion="Use a dotted command such as job.result, or omit --command for the full catalog.",
            )
        manifest["commands"] = entries
        manifest["command_count"] = len(entries)
    envelope = Envelope(
        command="agent.manifest",
        status="success",
        data=manifest,
        agent_hints=AgentHints(
            insights=["This manifest is generated from the live argparse command tree."],
        ),
    )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_agent_skill(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    envelope = app.agent_skill()
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_agent_skill_install(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    invocation = args.invocation or _detect_cli_name()
    envelope = app.skill_install(
        platform=args.platform,
        invocation=invocation,
        dir_override=_resolve_dir_override(args),
        force=getattr(args, "force", False),
    )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_agent_skill_update(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    dir_override = _resolve_dir_override(args)
    envelope = app.skill_update(
        platform=args.platform,
        all_platforms=getattr(args, "all_platforms", False),
        # Keep None distinct from an explicit override. MaxCApp resolves an
        # omitted value from each target's installed marker independently.
        invocation=args.invocation,
        dir_override=dir_override,
    )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_agent_skill_uninstall(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    envelope = app.skill_uninstall(
        platform=args.platform,
        dir_override=_resolve_dir_override(args),
        force=args.force,
    )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_agent_skill_list(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    envelope = app.skill_list()
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_agent_skill_diff(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    envelope = app.skill_diff(
        platform=args.platform,
        unified=getattr(args, "unified", False),
        dir_override=_resolve_dir_override(args),
    )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_agent_skill_path(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    envelope = app.skill_path(
        platform=args.platform,
        source=getattr(args, "source", False),
        dir_override=_resolve_dir_override(args),
    )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _detect_cli_name() -> str:
    """Return the current standalone or Alibaba Cloud CLI invocation.

    The value is used directly as {{cli}} in SKILL templates.
    Example: MAXC_CLI_NAME='aliyun maxc' renders all commands as `aliyun maxc ...`.
    """
    return current_cli_entry_point()


def _resolve_dir_override(args: argparse.Namespace) -> Path | None:
    raw = getattr(args, "dir_override", None)
    return Path(raw).expanduser() if raw else None
