"""Session command registration and handlers."""

from __future__ import annotations

import argparse
from typing import TYPE_CHECKING, TextIO

from ..commands.registry import _add_required_subparsers, _make_parser
from ..exceptions import ValidationError
from ..presentation.results import _emit_envelope

if TYPE_CHECKING:
    from ..app import MaxCApp


def register(subparsers):
    session_parser = _make_parser(subparsers, "session", "session", help="Session management - switch project/schema")
    session_subparsers = _add_required_subparsers(
        session_parser,
        dest="session_command",
    )

    session_set = _make_parser(session_subparsers, "set", "session.set", help="Set current project and/or schema for this session")
    session_set.description = "Set at least one of --project and --schema."
    session_set.add_argument("--project", help="Project name")
    session_set.add_argument("--schema", help="Schema name")
    session_set.add_argument("--json", action="store_true", help="Output as JSON envelope")
    session_set.set_defaults(handler=_handle_session_set)

    session_show = _make_parser(session_subparsers, "show", "session.show", help="Show current session settings")
    session_show.add_argument("--json", action="store_true", help="Output as JSON envelope")
    session_show.set_defaults(handler=_handle_session_show)

    session_unset = _make_parser(session_subparsers, "unset", "session.unset", help="Clear session override, revert to env/config")
    session_unset.add_argument("--json", action="store_true", help="Output as JSON envelope")
    session_unset.set_defaults(handler=_handle_session_unset)


def _handle_session_set(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    """Set current project and/or schema for the session."""
    project = args.project
    schema = args.schema

    if not project and not schema:
        raise ValidationError("At least one of `--project` or `--schema` must be specified.")

    envelope = app.session_set(
        project=project,
        schema=schema,
        target_config_path=args.requested_config_path,
    )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_session_show(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    """Show current session settings."""
    envelope = app.session_show(target_config_path=args.requested_config_path)
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_session_unset(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    """Clear session override."""
    envelope = app.session_unset(target_config_path=args.requested_config_path)
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")
