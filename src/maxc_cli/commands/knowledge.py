"""Knowledge command registration and handlers."""

from __future__ import annotations

import argparse
from typing import TYPE_CHECKING, TextIO

from ..commands.registry import _add_required_subparsers, _make_parser
from ..contracts.mcp_inputs import ASK, SEARCH, SNAPSHOT, validate
from ..presentation.results import _emit_envelope
from . import mcp_inputs

if TYPE_CHECKING:
    from ..app import MaxCApp


def register(subparsers, schemas=None):
    schemas = schemas or SNAPSHOT
    knowledge = _make_parser(
        subparsers,
        "knowledge",
        "knowledge",
        aliases=["kb"],
        help="Query the MaxCompute knowledge base (documentation-backed, cited)",
    )
    knowledge_commands = _add_required_subparsers(knowledge, dest="knowledge_command")

    kb_ask = _make_parser(
        knowledge_commands,
        "ask",
        "knowledge.ask",
        help="Ask a natural-language MaxCompute question and get a cited answer",
    )
    mcp_inputs.register(kb_ask, ASK, schemas[ASK])
    kb_ask.add_argument("--json", action="store_true", help="Output as JSON envelope")
    kb_ask.set_defaults(handler=_handle_knowledge)

    kb_search = _make_parser(
        knowledge_commands,
        "search",
        "knowledge.search",
        help="Search MaxCompute documentation for exact passages",
    )
    mcp_inputs.register(kb_search, SEARCH, schemas[SEARCH])
    kb_search.add_argument("--json", action="store_true", help="Output as JSON envelope")
    kb_search.set_defaults(handler=_handle_knowledge)


def _handle_knowledge(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    arguments = mcp_inputs.values(args)
    props = args.mcp_input_schema["properties"]
    region = app.config.default_region
    if "region" in props and isinstance(region, str) and region:
        arguments.setdefault("region", region)
    if hasattr(args, "question"):
        arguments["question"] = args.question
        method = app.kb_ask
        value = args.question
    else:
        arguments["query"] = args.query
        method = app.kb_search
        value = args.query
    validate(args.mcp_input_schema, arguments, allow_write=args.allow_write)
    envelope = method(value, mcp_arguments=arguments, command_group=args.command_group)
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")
