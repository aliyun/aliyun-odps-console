"""Public examples and scalar input adapters for semantic commands."""

from __future__ import annotations

import argparse
import json
import math
import re
from typing import Any

from ..contracts.semantic import SECTIONS
from ..exceptions import ValidationError


class _InvalidAnnotationJSON(ValidationError):
    error_code = "INVALID_JSON"


def add_annotation_options(parser):
    for option, legacy, usage in (
        ("column", "column-semantics", "NAME=DESCRIPTION, e.g. 'uid=Customer ID'"),
        ("relation", "relations", "COLUMN=TABLE.COLUMN, e.g. uid=users.id"),
        ("stat", "stats", "KEY=VALUE, e.g. rows=4200 (decimal numbers or text)"),
    ):
        group = parser.add_mutually_exclusive_group()
        group.add_argument("--" + option, action="append", help=usage + ". Repeat for more entries.")
        group.add_argument("--" + legacy, help=argparse.SUPPRESS)


def _entries(values, flag):
    seen = set()
    for raw in values:
        key, _, value = raw.partition("=")
        key, value = key.strip(), value.strip()
        if not key or not value:
            raise ValidationError(f"--{flag} requires a nonempty name and value separated by '='.")
        entry = (key, value) if flag == "relation" else key
        if entry in seen:
            raise ValidationError(f"Duplicate --{flag} entry for {key}.")
        seen.add(entry)
        yield key, value


def _stat_value(value: str):
    if re.fullmatch(r"-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?", value):
        try:
            if not any(c in value for c in ".eE"):
                return int(value)
            number = float(value)
            if math.isfinite(number):
                return number
        except ValueError:
            pass
        raise ValidationError("The --stat number is out of range.")
    return value


def annotation_fields(args) -> dict[str, Any]:
    fields = {}
    for field in ("column_semantics", "relations", "stats"):
        legacy = getattr(args, field)
        if legacy is not None:
            try:
                fields[field] = json.loads(legacy)
            except (ValueError, RecursionError) as exc:
                raise _InvalidAnnotationJSON(f"Invalid JSON for --{field.replace('_', '-')}.",
                                             suggestion="Use --column, --relation or --stat instead.") from exc
    if args.column:
        fields["column_semantics"] = [
            {"name": name, "description": description}
            for name, description in _entries(args.column, "column")
        ]
    if args.relation:
        relations = []
        for column, target in _entries(args.relation, "relation"):
            parts = target.split(".")
            if not 2 <= len(parts) <= 4 or not all(part.strip() for part in parts):
                raise ValidationError("Use --relation COLUMN=TABLE.COLUMN, e.g. --relation uid=users.id.")
            relations.append({"column": column, "target": target})
        fields["relations"] = relations
    if args.stat:
        fields["stats"] = {key: _stat_value(value) for key, value in _entries(args.stat, "stat")}
    return fields


def _table_references(names):
    if not names or len(names) > 20:
        raise ValidationError("Supply --table PROJECT.TABLE or PROJECT.SCHEMA.TABLE once per table (1 to 20).")
    references = []
    for name in names:
        parts = name.split(".")
        if len(parts) not in (2, 3) or not all(part and part == part.strip() for part in parts):
            raise ValidationError("Use --table PROJECT.TABLE or --table PROJECT.SCHEMA.TABLE.")
        ref = {"project": parts[0], "table": parts[-1]}
        if len(parts) == 3:
            ref["schema"] = parts[1]
        if ref in references:
            raise ValidationError("Duplicate --table. Supply each table only once.")
        references.append(ref)
    return references


def package_definition(args, *, create):
    """Return only the package fields explicitly selected for creation or editing."""
    clear_tags = getattr(args, "clear_tags", False)
    if args.file is not None:
        if args.package_tables or args.tag or args.description is not None or clear_tags:
            raise ValidationError("Do not combine --file with package field options.")
        return None
    definition: dict[str, Any] = {}
    if create or args.package_tables:
        definition["dataScope"] = {"dataReferences": _table_references(args.package_tables)}
    if args.tag or clear_tags:
        if args.tag and any(not tag.strip() for tag in args.tag):
            raise ValidationError("Each --tag requires a nonempty value.")
        definition["tags"] = args.tag or []
    if args.description is not None:
        definition["description"] = args.description
    if not definition:
        raise ValidationError("Supply --description, --tag, --clear-tags, --table or an exported draft via --file.")
    return definition


def configure(parser, public_path):
    """Use the mounted command's executable name, including the aliyun wrapper."""
    if public_path not in _HELP:
        return
    notes, *examples = _HELP[public_path]
    parser.epilog = notes + "\n\nExample\n" + "\n".join("  " + parser.prog + " " + args for args in examples)


_TABLE = ("Use TABLE, SCHEMA.TABLE or PROJECT.SCHEMA.TABLE. For a short name, use\n"
          "--project and --schema or the active project and schema (falls back to schema default).")
_SECTIONS = "For --sections, use a comma-separated list of " + ", ".join(SECTIONS) + "."
_DRAFT = ("Set --description, --tag, --clear-tags or --table directly. --table replaces the package scope.\n"
          "An existing draft keeps its content. A first draft starts with the selected package scope.\n"
          "For content edits, use --file alone. Start with semantic package export sales --output sales.json.\n"
          "Edit object.description, object.tags, object.dataScope or content sections only.\n"
          "Keep identity and revisionId unchanged. Omitted sections stay unchanged.\n"
          "Keep content.dataReferences for a first draft. An empty list clears a list section.")
_GUARD = "Replace the example IDs with reviewed values from semantic package get sales --overview."

_HELP = {
    "semantic.annotation.set": (
        "Replace one local annotation. Supply at least one content flag and --allow-write.\n"
        "Omitted fields are cleared. Quote values containing spaces.\n" + _TABLE,
        "demo.sales.orders --desc 'Order facts' --column 'uid=Customer ID' "
        "--relation uid=users.id --stat rows=4200 --allow-write",
        "orders --project demo --use-cases reporting analytics --sample-questions 'Top customers?' --allow-write",
    ),
    "semantic.annotation.get": (
        "Read the local cache for one table.\n" + _TABLE,
        "demo.sales.orders",
    ),
    "semantic.annotation.list-missing": (
        "Inspect tables in the local metadata cache. The active project and all schemas are used by default.",
        "--project demo --schema sales",
    ),
    "semantic.annotation.clear": (
        "Remove local annotations only. Choose one table or --all, and supply --allow-write.\n"
        "--all requires --force and covers every schema of the selected project unless --schema is set.\n" + _TABLE,
        "demo.sales.orders --allow-write",
        "--all --project demo --schema sales --force --allow-write",
    ),
    "semantic.package.list": (
        "Lists one page. Repeat the filters with --page-token set to nextPageToken while hasMore is true.",
        "--page-size 20 --by-tag sales",
    ),
    "semantic.package.get": (
        "Reads USER_DRAFT by default. --revision requires --source PUBLISHED.\n"
        "For --overview, omit --source, --revision and --compare-to. Use --sections all to include content.\n"
        "Compare two different current sources without --revision.\n" + _SECTIONS + "\n"
        "Read --lineage separately (default PUBLISHED) without --overview, --metadata-only,\n"
        "--revision or --compare-to. Choose a zero-based node or pagination, never both.\n"
        "For a next page use nextOffset with --lineage-page-offset and revisionId with --expected-revision.",
        "sales --overview",
        "sales --source USER_DRAFT --compare-to PUBLISHED --sections glossary,metricDefinitions",
        "sales --lineage --lineage-page-size 100",
    ),
    "semantic.package.revisions": (
        "Returns up to 20 recent published revisions. Use revisionId with semantic package get --source PUBLISHED --revision.",
        "sales",
    ),
    "semantic.package.export": (
        "Defaults to USER_DRAFT. Only a USER_DRAFT export can be edited for diff and apply.\n"
        "For a historical export use --source PUBLISHED with --revision. Refuses existing paths without --overwrite.",
        "sales --output sales.json",
    ),
    "semantic.package.create": (
        "Creates an unpublished package. Supply 1 to 20 distinct tables and confirm with --yes --allow-write.\n"
        "Use --table PROJECT.TABLE or --table PROJECT.SCHEMA.TABLE for each table.",
        "sales --table demo.sales.orders --table demo.sales.users --description 'Order facts' --tag finance --yes --allow-write",
    ),
    "semantic.package.diff": (
        _DRAFT + "\nReview changes and save planDigest for semantic package apply. This command does not write.",
        "sales --description 'Order facts' --tag finance",
        "sales --file sales.json",
    ),
    "semantic.package.apply": (
        _DRAFT + "\nRun semantic package diff with the same edits first. Set PLAN_DIGEST to its reviewed planDigest.\n"
        "Repeat the exact arguments with --yes --allow-write. If anything changed, review a fresh diff.",
        'sales --description "Order facts" --tag finance --plan-digest "$PLAN_DIGEST" --yes --allow-write',
        'sales --file sales.json --plan-digest "$PLAN_DIGEST" --yes --allow-write',
    ),
    "semantic.package.publish": (
        _GUARD + "\nUse semantic_spec_id and the revision ID of the chosen source. Review its dataReferences\n"
        "and semanticModel before publishing. Both are required. Confirm with --yes --allow-write.",
        "sales --source USER_DRAFT --expected-spec-id spec_1 --expected-revision draft_2 --yes --allow-write",
    ),
    "semantic.package.delete": (
        _GUARD + "\nCheck semantic_spec_id before deleting the remote package. Confirm with --yes --allow-write.",
        "sales --expected-spec-id spec_1 --yes --allow-write",
    ),
    "semantic.context.search": (
        "Supply --query (up to 4096 UTF-8 bytes) or --name for a single published package.\n" + _SECTIONS + "\n"
        "To resume, run readNext.argv or keep --name, --expected-spec-id, --revision and --sections\n"
        "from that result and repeat --section-hash SECTION=sha256:HEX for each returned hash.\n"
        "For the second example, set GLOSSARY_HASH to sectionHashes.glossary including the sha256: prefix.",
        "--query 'sales revenue' --project demo --tables orders --tables users --sections glossary,semanticModel",
        '--name sales --expected-spec-id spec_1 --revision published_2 --sections glossary '
        '--section-hash "glossary=$GLOSSARY_HASH"',
    ),
    "semantic.suggestions.generate": (
        "Preview without --yes. Repeat with the returned specId as --expected-spec-id, --yes and --allow-write.\n"
        "auto and use-existing use --data-scan-name or the package's linked scan.\n"
        "create-new and create-if-missing require --data-scan-name and --execution-project.\n"
        "Lineage options require create-new with explicit LINEAGE. Start must precede the exclusive end.\n"
        "Depth defaults to 1 in each direction (minimum -1, both directions cannot be 0).",
        "sales --selection create-new --data-scan-name sales_scan --execution-project demo",
        "sales --selection create-new --data-scan-name sales_scan --execution-project demo "
        "--expected-spec-id spec_1 --yes --allow-write",
    ),
    "semantic.suggestions.status": (
        "Pass the dataScanName returned by generate. Defaults to the latest job.\n"
        "If an exact job lookup returns nextCursor, repeat --job-id with --cursor set to that value.",
        "sales_scan --job-id job_1",
    ),
    "semantic.suggestions.apply": (
        _GUARD + "\nUse system_suggestions_revision_id and, if a draft exists, user_draft_revision_id.\n"
        "Only apply sections present in SYSTEM_SUGGESTIONS. Confirm with --yes --allow-write.\n"
        "This updates USER_DRAFT without publishing.\n"
        + _SECTIONS + "\nYou may also select lineage. Include dataReferences with lineage for the first draft.",
        "sales --expected-spec-id spec_1 --expected-draft-revision draft_2 "
        "--expected-suggestions-revision suggestions_3 --sections glossary --yes --allow-write",
    ),
    "optimize.vector-index.plan": (
        "Calculate HGraph settings and SQL drafts locally. No query is run and no index is created.\n"
        "Use the complete UTF-8 SHOW CREATE TABLE result for the base table (STORED AS and\n"
        "TBLPROPERTIES with 'transactional'='true' and 'table.format.version'='2').\n"
        "Choose --ddl-file or --base-table-ddl. Supply --base-partition only for a partitioned base table.\n"
        "Use distinct ID and vector columns. Verify that the shadow table and index names are unused.",
        "--base-table demo.embeddings --base-id-col id --base-vector-col embedding "
        "--query-table demo.queries --query-id-col id --query-vector-col embedding "
        "--distance-type cosine --top-k 10 --base-rows 1000000 --dim 128 "
        "--shadow-table demo.shadow --index-name demo_hgraph --ddl-file embeddings.sql",
    ),
}
