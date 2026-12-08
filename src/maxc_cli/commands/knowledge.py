"""Knowledge command registration and handlers."""

from __future__ import annotations

import argparse
from typing import TYPE_CHECKING, TextIO

from ..commands.registry import _add_required_subparsers, _make_parser, nonneg_int, positive_int
from ..presentation.results import _emit_envelope

if TYPE_CHECKING:
    from ..app import MaxCApp


def register(subparsers):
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
    kb_ask.add_argument(
        "question",
        help="Question in natural language, e.g. \"how do I write an ODPS JOIN hint?\"",
    )
    kb_ask.add_argument(
        "--max-docs",
        type=positive_int,
        default=None,
        help="Maximum source documents to retrieve (default: server decides)",
    )
    kb_ask.add_argument(
        "--region",
        help="Region for retrieval and answering (default: configured default_region)",
    )
    kb_ask.add_argument("--json", action="store_true", help="Output as JSON envelope")
    kb_ask.set_defaults(handler=_handle_kb_ask)

    kb_search = _make_parser(
        knowledge_commands,
        "search",
        "knowledge.search",
        help="Search MaxCompute documentation for exact passages",
    )
    kb_search.add_argument("query", help="Keyword or phrase to locate in documentation")
    kb_search.add_argument(
        "--limit",
        type=positive_int,
        default=5,
        help="Maximum documents to return (default 5)",
    )
    kb_search.add_argument(
        "--context-lines",
        dest="context_lines",
        type=nonneg_int,
        default=None,
        help="Lines of surrounding context per match (sets before/after lines)",
    )
    kb_search.add_argument(
        "--region",
        help="Region for query embedding and rerank (default: configured default_region)",
    )
    kb_search.add_argument("--json", action="store_true", help="Output as JSON envelope")
    kb_search.set_defaults(handler=_handle_kb_search)


def _handle_kb_ask(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    envelope = app.kb_ask(
        args.question,
        max_docs=getattr(args, "max_docs", None),
        region=getattr(args, "region", None),
        command_group=args.command_group,
    )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_kb_search(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    envelope = app.kb_search(
        args.query,
        limit=getattr(args, "limit", 5),
        context_lines=getattr(args, "context_lines", None),
        region=getattr(args, "region", None),
        command_group=args.command_group,
    )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")
