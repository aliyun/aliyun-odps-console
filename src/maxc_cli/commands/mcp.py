"""Mcp command registration and handlers."""

from __future__ import annotations

import argparse
import sys
from typing import TYPE_CHECKING, TextIO

from ..commands.registry import _add_required_subparsers, _make_parser
from ..presentation.help_format import AliyunRawTextFormatter

if TYPE_CHECKING:
    from ..app import MaxCApp


def register(subparsers):
    mcp_parser = _make_parser(
        subparsers,
        "mcp",
        "mcp",
        help="Expose MaxCompute MCP tools to a local MCP client",
    )
    mcp_subparsers = _add_required_subparsers(mcp_parser, dest="mcp_command")

    mcp_serve = _make_parser(
        mcp_subparsers,
        "serve",
        "mcp.serve",
        help="Serve remote MaxCompute MCP tools over stdio using maxc credentials",
        description=(
            "Start a newline-delimited JSON-RPC MCP server on stdin/stdout that\n"
            "bridges the hosted MaxCompute MCP tool set, authorized by the identity\n"
            "already configured for maxc (no second login).\n"
            "\n"
            "Only tools annotated read-only are callable by default. --allow-write\n"
            "also exposes mutation tools; several tools bill MaxAgent credits.\n"
            "Configure your MCP client to require approval for any tool that is not\n"
            "annotated readOnly.\n"
            "\n"
            "Requires `mcp.enabled: true`. Point an MCP client at this process, e.g.\n"
            '  {"command": "maxc", "args": ["agent", "mcp", "serve"]}'
        ),
        formatter_class=AliyunRawTextFormatter,
    )
    mcp_serve.add_argument(
        "--tools",
        choices=["remote"],
        default="remote",
        help=argparse.SUPPRESS,
    )
    mcp_serve.add_argument(
        "--protocol-version",
        dest="protocol_version",
        help=argparse.SUPPRESS,
    )
    mcp_serve.set_defaults(handler=_handle_mcp_serve)


def _handle_mcp_serve(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    """Run the stdio MCP bridge instead of emitting an envelope.

    This path bypasses ``_emit_envelope`` entirely: stdout is the protocol channel,
    so a human-readable banner or a stray diagnostic printed there would be parsed
    as a JSON-RPC frame by the client. Everything informational goes to stderr.
    """
    from maxc_cli import __version__

    from .mcp_stdio import StdioServer, warn_exposure

    if args.protocol_version:
        # Reserved for a future negotiation override; nothing varies on it today.
        print(
            "maxc agent mcp serve: --protocol-version is accepted but ignored; "
            "the version is negotiated with the client.",
            file=args.stderr or sys.stderr,
        )
    try:
        client = app._mcp_client()
        tools = client.list_tools()
    except Exception as exc:  # noqa: BLE001 -- startup failures must not touch stdout
        print(f"maxc agent mcp serve: cannot start: {exc}", file=args.stderr or sys.stderr)
        suggestion = getattr(exc, "suggestion", None)
        if suggestion:
            print(f"  {suggestion}", file=args.stderr or sys.stderr)
        raise SystemExit(2)

    warn_exposure(
        args.stderr or sys.stderr,
        project=app.config.default_project,
        region=app.config.default_region,
        tool_count=len(tools),
        endpoint=client.url,
        allow_write=args.allow_write,
    )
    server = StdioServer(
        client,
        read=sys.stdin.buffer,
        write=sys.stdout.buffer,
        log=lambda message: print(f"maxc agent mcp serve: {message}", file=args.stderr or sys.stderr),
        server_version=__version__,
        allow_write=args.allow_write,
        tools=tools,
    )
    raise SystemExit(server.run())
