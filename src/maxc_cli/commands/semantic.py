"""Semantic command registration and handlers."""

from __future__ import annotations

import argparse
from typing import TYPE_CHECKING, TextIO

from ..commands.registry import _add_required_subparsers, _make_parser, positive_int
from ..presentation.results import _emit_envelope

if TYPE_CHECKING:
    from ..app import MaxCApp


def register(subparsers):
    semantic_parser = _make_parser(subparsers, "semantic", "semantic", help="Manage remote versioned semantic packages")
    semantic_commands = _add_required_subparsers(semantic_parser, dest="semantic_command")
    summaries = {
        "list": "List one page of account-scoped packages",
        "get": "Read complete versioned content",
        "revisions": "List recent published revisions",
        "export": "Export a revision-bound editable JSON document",
        "create": "Create a package object without publishing",
        "diff": "Review a draft file against its remote snapshot",
        "apply": "Apply an exact reviewed draft plan",
        "publish": "Publish an exact reviewed semantic revision",
        "delete": "Delete an exact package identity",
    }
    for operation, summary in summaries.items():
        child = _make_parser(semantic_commands, operation, "semantic." + operation, help=summary)
        if operation != "list":
            child.add_argument("name", help="Exact semantic package name")
        child.add_argument("--namespace", help="Verified main-account ID; auto-discovered from authenticated account identity when omitted")
        child.add_argument("--json", action="store_true", help="Output JSON envelope")
        if operation == "list":
            child.add_argument("--page-size", type=positive_int, default=20,
                               help="Packages per page (1-100; default: 20)")
            child.add_argument("--page-token", help="Opaque nextPageToken from the previous page")
            child.add_argument("--by-table", help="Filter packages by table")
            child.add_argument("--by-tag", help="Filter packages by an exact tag")
        if operation in ("get", "export"):
            child.add_argument("--source", choices=["USER_DRAFT", "SYSTEM_SUGGESTIONS", "PUBLISHED"],
                               default="USER_DRAFT" if operation == "export" else None,
                               help="Semantic revision source to read")
            child.add_argument("--revision", help="Exact Published revision; requires --source PUBLISHED")
        if operation == "get":
            child.add_argument("--overview", action="store_true", help="Read the package identity and three version pointers")
            child.add_argument("--metadata-only", action="store_true", help="Describe selected sections without returning their content")
            child.add_argument("--sections", help="Comma-separated sections to return")
            child.add_argument("--compare-to", choices=["USER_DRAFT", "SYSTEM_SUGGESTIONS", "PUBLISHED"],
                               help="Second source to compare with --source")
            child.add_argument("--expected-spec-id", help="Require the previously observed package ID")
        if operation == "export":
            child.add_argument("--output", required=True, help="Destination path for the exported JSON document")
            child.add_argument("--overwrite", action="store_true", help="Replace an existing output file")
        if operation in ("create", "diff", "apply"):
            child.add_argument("--file", required=True, help="UTF-8 JSON definition or exported draft document")
        if operation in ("create", "apply", "publish", "delete"):
            child.add_argument("--yes", action="store_true", help="Confirm this exact reviewed mutation")
        if operation == "apply":
            child.add_argument("--plan-digest", required=True, help="planDigest from the reviewed diff")
        if operation in ("publish", "delete"):
            child.add_argument("--expected-spec-id", required=True,
                               help="Immutable package ID from the reviewed object")
        if operation == "publish":
            child.add_argument("--expected-revision", required=True,
                               help="Exact source revision approved for publication")
            child.add_argument("--source", choices=["USER_DRAFT", "SYSTEM_SUGGESTIONS"], default="USER_DRAFT",
                               help="Source revision to publish (default: USER_DRAFT)")
        child.set_defaults(handler=_handle_semantic, resolved_command="semantic." + operation)

    context = _make_parser(
        semantic_commands, "search-context", "semantic.search-context",
        help="Search Published context or read sections of an exact immutable version",
    )
    context.add_argument("--name", help="Exact semantic package name; bypasses query discovery")
    context.add_argument("--query", help="Bounded lexical query used to discover Published context")
    context.add_argument("--namespace", help="Verified main-account ID; auto-discovered from authenticated account identity when omitted")
    context.add_argument("--revision", help="Exact Published revision; requires --name")
    context.add_argument("--expected-spec-id", help="Require the previously observed package ID for --name")
    context.add_argument("--project", help="Restrict context to data references in this project")
    context.add_argument("--schema", help="Restrict context to this schema; requires --project")
    context.add_argument("--table", help="Restrict context to an exact table short name; requires --project")
    context.add_argument("--tables", action="append", help="Restrict discovery to these exact table short names")
    context.add_argument("--sections", help="Comma-separated Published sections")
    context.add_argument("--section-hashes", help="JSON map of section names to returned SHA-256 digests")
    context.add_argument("--max-packages", type=positive_int, default=10,
                         help="Maximum packages to return (1-20; default: 10)")
    context.add_argument("--max-tokens", type=positive_int, default=8000, help="Context budget at four UTF-8 bytes per token")
    context.add_argument("--json", action="store_true", help="Emit the v2 JSON envelope")
    context.set_defaults(handler=_handle_semantic, resolved_command="semantic.search-context")

    suggestions = _make_parser(semantic_commands, "suggestions", "semantic.suggestions", help="Manage DataScan suggestions")
    suggestion_commands = _add_required_subparsers(suggestions, dest="suggestion_command")
    generate = _make_parser(
        suggestion_commands, "generate", "semantic.suggestions.generate", help="Accept an exact DataScan generation request",
    )
    generate.add_argument("name", help="Exact semantic package name")
    generate.add_argument("--expected-spec-id", help="Immutable package ID from the reviewed object")
    generate.add_argument("--selection", choices=["auto", "use-existing", "create-if-missing", "create-new"], default="auto",
                          help="DataScan selection strategy (default: auto)")
    generate.add_argument("--data-scan-name", help="Existing or new DataScan name, depending on --selection")
    generate.add_argument("--execution-project", help="Project that executes a newly created DataScan")
    generate.add_argument("--generation-scopes", help="Comma-separated DataScan generation scopes")
    generate.add_argument("--yes", action="store_true", help="Confirm the exact DataScan action")
    status = _make_parser(
        suggestion_commands, "status", "semantic.suggestions.status", help="Read a DataScan job without initiating a run",
    )
    status.add_argument("data_scan_name", help="Exact DataScan name")
    status.add_argument("--job-id", help="Exact DataScan job ID to read")
    status.add_argument("--cursor", help="Continuation from an exact job lookup")
    apply_suggestions = _make_parser(
        suggestion_commands, "apply", "semantic.suggestions.apply", help="Apply sections of an exact suggestions revision",
    )
    apply_suggestions.add_argument("name", help="Exact semantic package name")
    apply_suggestions.add_argument("--expected-spec-id", help="Immutable package ID from the reviewed object")
    apply_suggestions.add_argument("--expected-draft-revision", help="Expected current USER_DRAFT revision")
    apply_suggestions.add_argument("--expected-suggestions-revision", required=True,
                                   help="Exact SYSTEM_SUGGESTIONS revision to apply")
    apply_suggestions.add_argument("--sections", required=True, help="Comma-separated sections to apply")
    apply_suggestions.add_argument("--yes", action="store_true", help="Confirm the exact source and target versions")
    for operation, child in (("generate", generate), ("status", status), ("apply", apply_suggestions)):
        child.add_argument("--namespace", help="Verified main-account ID; auto-discovered from authenticated account identity when omitted")
        child.add_argument("--json", action="store_true", help="Emit the v2 JSON envelope")
        child.set_defaults(handler=_handle_semantic, resolved_command="semantic.suggestions." + operation)


def _handle_semantic(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    keys = ("name", "page_size", "page_token", "by_table", "by_tag", "source", "revision", "overview", "metadata_only",
            "output", "overwrite", "file", "yes", "plan_digest", "expected_spec_id", "expected_revision",
            "sections", "compare_to", "query", "project", "schema", "table", "tables", "section_hashes",
            "max_packages", "max_tokens", "data_scan_name", "job_id", "cursor", "selection",
            "execution_project", "generation_scopes", "expected_draft_revision", "expected_suggestions_revision")
    options = {key: getattr(args, key) for key in keys if hasattr(args, key)}
    operation = args.resolved_command.removeprefix("semantic.")
    envelope = app.semantic_manage(operation, namespace=args.namespace, **options)
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")
