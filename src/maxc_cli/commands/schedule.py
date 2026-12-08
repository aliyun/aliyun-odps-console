"""Schedule command registration and handlers."""

from __future__ import annotations

from typing import TYPE_CHECKING

from ..commands.registry import _add_required_subparsers, _make_parser
from ..commands.resource import _add_ops_command, _add_ops_write_commands

if TYPE_CHECKING:
    pass


def register(subparsers):
    schedule = _make_parser(subparsers, "schedule", "schedule", help="Manage MaxAgent Ops schedules")
    schedule_commands = _add_required_subparsers(schedule, dest="schedule_command")
    _add_ops_write_commands(schedule_commands, "schedule")
    for name, section, summary in (
        ("list", "list", "List caller-owned MaxAgent schedules"),
        ("get", "detail", "Read an exact MaxAgent schedule by task ID"),
        ("runs", "executions", "List executions of an exact MaxAgent schedule"),
    ):
        _add_ops_command(schedule_commands, name, f"schedule.{name}", "agent_schedule_get", summary).set_defaults(request_section=section)
