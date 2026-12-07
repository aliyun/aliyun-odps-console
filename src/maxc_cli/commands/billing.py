"""Billing command registration and handlers."""

from __future__ import annotations

from typing import TYPE_CHECKING

from ..commands.registry import _add_required_subparsers, _make_parser
from ..commands.resource import _add_ops_command

if TYPE_CHECKING:
    pass


def register(subparsers):
    billing = _make_parser(subparsers, "billing", "billing", help="Read billing information")
    billing_commands = _add_required_subparsers(billing, dest="billing_command")
    for name, operation, summary in (
        ("estimate", "billing_charges_query", "Read source list-price estimates"),
        ("daily-summary", "billing_daily_summary", "Read source daily cost summaries grouped by project or fee item"),
        ("actual", "billing_actual_query", "Read an exact billing instance or settlement record"),
        ("metering", "billing_metering_get", "Read source compute metering for an exact project and window"),
    ):
        parser = _add_ops_command(billing_commands, name, f"billing.{name}", operation, summary)
        if name in {"estimate", "daily-summary"}:
            parser.epilog += (
                "\n\nSet TIMEZONE to the billing source's IANA time zone "
                "(for example, Asia/Shanghai if the source uses it). "
                "Use whole source days with an exclusive end. If supplied, window.timezone must match."
            )
