"""Meta command registration and handlers."""

from __future__ import annotations

import argparse
import sys
from typing import TYPE_CHECKING, Any, TextIO

from ..commands.registry import _add_required_subparsers, _make_parser, positive_int
from ..commands.resource import (
    _add_metadata_batch_args,
    _add_native_security,
    _add_ops_command,
    _add_ops_write_commands,
    _structured_request,
)
from ..contracts.native_operations import PROJECT_OPERATIONS
from ..exceptions import ValidationError
from ..models import Envelope
from ..presentation.results import _emit_envelope, _is_json_mode
from ..workflows.tenant_settings import EXPOSURE_ACKNOWLEDGEMENTS, TENANT_SETTING_KEYS
from .contracts import CommandContract, _manifest_condition, _manifest_effect
from .dw_inspect import register_table_reads
from .semantic_options import add_annotation_options, annotation_fields
from .vector_options import add_vector_options, vector_request

if TYPE_CHECKING:
    from ..app import MaxCApp


def _batch_tables(parser, sections):
    parser.add_argument("--table", dest="batch_tables", action="append",
                        help="Batch only. Repeat up to 16 short table names with --project and optional --schema")
    parser.add_argument("--section", dest="batch_sections", action="append", choices=sections,
                        help="Section to include in the batch (default all applicable sections)")
    action = "describe" if "structure" in sections else "freshness"
    command = "maxc catalog table " + action
    projects = ""
    if action == "describe":
        parser.add_argument("--target-project", dest="batch_projects", action="append",
                            help="Read properties of up to 16 exact projects. Use alone or with --section properties")
        projects = "\n  " + command + " --target-project my_proj --target-project other_proj --section properties"
    parser.epilog = (
        "Examples\n  " + command + " orders --project my_proj\n"
        "  " + command + " --project my_proj --table orders --table users --section " + sections[0] + projects
        + "\n\n" + parser.epilog
    )


def _table_request(args):
    tables = getattr(args, "batch_tables", None)
    projects = getattr(args, "batch_projects", None)
    if projects:
        if (tables or args.project or args.schema or args.table_name or args.file or args.stdin or args.full
                or args.metadata_only or args.batch_sections not in (None, ["properties"])):
            raise ValidationError("Use --target-project alone or with --section properties.")
        return {"targets": [{"kind": "project", "name": name} for name in projects], "sections": ["properties"]}
    if not tables:
        if getattr(args, "batch_sections", None):
            raise ValidationError("Use --section with a batch of explicit targets.")
        return _structured_request(args)
    if (not args.project or args.table_name or args.file or args.stdin or
            getattr(args, "full", False) or getattr(args, "metadata_only", False)):
        raise ValidationError("Batch reads require --project and --table, without single-table options or file input.")
    scope = {"kind": "table", "project": args.project}
    if args.schema:
        scope["schema"] = args.schema
    request = {"targets": [dict(scope, name=name) for name in tables]}
    if args.batch_sections:
        request["sections"] = args.batch_sections
    return request


def register(subparsers):
    meta_parser = _make_parser(subparsers, "meta", "meta", help="Metadata commands")
    meta_subparsers = _add_required_subparsers(meta_parser, dest="meta_command")

    meta_list = _make_parser(meta_subparsers, "list-tables", "meta.list-tables", help="List tables")
    meta_list.add_argument("--schema", help="Schema name (overrides session default)")
    meta_list.add_argument("--project", help="Target MaxCompute project")
    meta_list.add_argument("--prefix", help="Server-side table-name prefix")
    meta_list.add_argument("--type", dest="table_type", choices=["materialized-view"],
                           help="List only materialized views")
    meta_list.add_argument(
        "--limit", type=positive_int, default=None,
        help="Maximum tables to return (paginated; default: no limit / cache full list)",
    )
    meta_list.add_argument(
        "--cursor",
        help="Pagination cursor returned by a previous call (offset token)",
    )
    meta_list.add_argument("--json", action="store_true", help="Output as JSON envelope")
    meta_list.set_defaults(handler=_handle_meta_list_tables)

    meta_describe = _make_parser(meta_subparsers, "describe", "meta.describe", help="Describe a table")
    meta_describe.add_argument("table_name", nargs="?", metavar="[table_name]", help="Table name (schema.table or table)")
    _add_metadata_batch_args(meta_describe, example={
        "targets": [{"kind": "table", "project": "my_proj", "schema": "default", "name": "orders"}],
        "sections": ["structure"],
    }, guidance="Legacy --stdin or --file takes 1 to 16 targets of the same kind. Omit all scope and batch flags.")
    _batch_tables(meta_describe, ("structure", "properties", "definition"))
    meta_describe.add_argument("--schema", help="Schema name (overrides session default)")
    meta_describe.add_argument("--project", help="Target MaxCompute project")
    meta_describe.add_argument("--json", action="store_true", help="Output as JSON envelope")
    meta_describe.add_argument("--full", action="store_true", help="Show full column list (default is summary mode)")
    meta_describe.add_argument("--metadata-only", action="store_true", help="Read live table schema only, without rows, partition values or cache fallback")
    meta_describe.set_defaults(handler=_handle_meta_describe)

    meta_functions = _make_parser(meta_subparsers, "list-functions", "meta.list-functions", help="List registered functions")
    meta_functions.add_argument("--project", help="Target MaxCompute project")
    meta_functions.add_argument("--schema", help="Schema name (overrides session default)")
    meta_functions.add_argument("--prefix", help="Function alias prefix filter")
    meta_functions.add_argument("--limit", type=positive_int, default=50, help="Maximum functions to return (1-1000; default 50)")
    meta_functions.add_argument("--cursor", help="Scope-bound cursor returned by the previous function list")
    meta_functions.add_argument("--json", action="store_true", help="Output as JSON envelope")
    meta_functions.set_defaults(handler=_handle_meta_list_functions)

    meta_function = _make_parser(meta_subparsers, "describe-function", "meta.describe-function", help="Describe a registered function")
    meta_function.add_argument("function_name", help="Bare registered alias; select scope with --project / --schema")
    meta_function.add_argument("--project", help="Target MaxCompute project")
    meta_function.add_argument("--schema", help="Schema name (overrides session default)")
    meta_function.add_argument("--json", action="store_true", help="Output as JSON envelope")
    meta_function.set_defaults(handler=_handle_meta_describe_function)

    publish = _make_parser(
        meta_subparsers, "publish-function", "meta.publish-function",
        help="Create one Python or Java function and its resource without replacing existing objects",
    )
    publish.add_argument("function_name", help="Bare function alias")
    # --project normally changes the connection before dispatch. Here it asserts the active scope.
    publish.add_argument("--project", dest="publish_project", metavar="PROJECT", required=True,
                         help="Must match the active project")
    publish.add_argument("--schema", required=True, help="Must match the active schema (default if unset)")
    publish.add_argument("--class-name", required=True, help="module.Class for Python or package.Class for Java")
    publish.add_argument("--file", required=True, help="A .py or .jar filename in this directory, up to 16 MiB")
    publish.add_argument("--sha256", help="Approved lower-case SHA-256 from preflight, required for writes")
    publish.add_argument("--dry-run", action="store_true", help="Read the source and remote state without writing")
    publish.add_argument("--json", action="store_true", help="Output as JSON envelope")
    publish.set_defaults(handler=_handle_publish_function, maxc_contract=CommandContract(
        write_opt_in=lambda args: not args.dry_run,
        effects=lambda: [
            _manifest_effect("local", "read", "input_file"),
            _manifest_effect("remote", "read", "maxcompute_function_metadata"),
            _manifest_effect("remote", "read", "maxcompute_resource"),
            _manifest_effect("remote", "create", "maxcompute_resource",
                             when=_manifest_condition("dry_run", equals=False), confirmation="--sha256"),
            _manifest_effect("remote", "create", "maxcompute_function",
                             when=_manifest_condition("dry_run", equals=False), confirmation="--sha256"),
        ],
    ))

    meta_search = _make_parser(meta_subparsers, "search", "meta.search", help="Search tables")
    meta_search.add_argument("keyword", help="Search keyword")
    meta_search.add_argument("--schema", help="Schema name (overrides session default)")
    meta_search.add_argument("--project", help="Target MaxCompute project")
    meta_search.add_argument(
        "--scope", choices=("project", "visible-projects"),
        help="Use Catalog paging in one project or across all caller-visible projects",
    )
    meta_search.add_argument("--cursor", help="Catalog cursor from the same search and scope")
    meta_search.add_argument(
        "--limit", type=positive_int, default=20,
        help="Maximum matches to return (default 20)",
    )
    meta_search.add_argument("--json", action="store_true", help="Output as JSON envelope")
    meta_search.set_defaults(handler=_handle_meta_search)

    meta_search_columns = _make_parser(meta_subparsers, "search-columns", "meta.search-columns", help="Search columns")
    meta_search_columns.add_argument("keyword", help="Search keyword")
    meta_search_columns.add_argument("--schema", help="Schema name (overrides session default)")
    meta_search_columns.add_argument("--project", help="Target MaxCompute project")
    meta_search_columns.add_argument(
        "--limit", type=positive_int, default=20,
        help="Maximum matches to return (default 20)",
    )
    meta_search_columns.add_argument("--json", action="store_true", help="Output as JSON envelope")
    meta_search_columns.set_defaults(handler=_handle_meta_search_columns)

    meta_partition = _make_parser(
        meta_subparsers, "partition", "meta.partition",
        help="Read metadata and modification times for one exact partition without listing partitions.",
    )
    meta_partition.add_argument("table_name", help="Table name (schema.table or table)")
    meta_partition.add_argument("--partition", required=True, help="Complete partition key, e.g. ds=20260101,region=cn")
    meta_partition.add_argument("--project", help="Target MaxCompute project")
    meta_partition.add_argument("--schema", help="Schema name (overrides session default)")
    meta_partition.add_argument("--json", action="store_true", help="Output as JSON envelope")
    meta_partition.set_defaults(handler=_handle_meta_partition)

    meta_latest_partition = _make_parser(
        meta_subparsers, "latest-partition", "meta.latest-partition",
        help="Show the latest partition. For partitioned tables, the lookup may list partitions internally.",
    )
    meta_latest_partition.add_argument("table_name", help="Table name (schema.table or table)")
    meta_latest_partition.add_argument("--schema", help="Schema name (overrides session default)")
    meta_latest_partition.add_argument("--project", help="Target MaxCompute project")
    meta_latest_partition.add_argument("--json", action="store_true", help="Output as JSON envelope")
    meta_latest_partition.set_defaults(handler=_handle_meta_latest_partition)

    meta_freshness = _make_parser(
        meta_subparsers, "freshness", "meta.freshness",
        help="Estimate table freshness from partition keys or the table update time. May list partitions internally.",
    )
    meta_freshness.add_argument("table_name", nargs="?", metavar="[table_name]", help="Table name (schema.table or table)")
    _add_metadata_batch_args(meta_freshness, example={
        "targets": [{"kind": "table", "project": "my_proj", "schema": "default", "name": "orders"}],
        "sections": ["freshness"],
    }, guidance="Legacy --stdin or --file takes 1 to 16 tables. Omit all scope and batch flags.")
    _batch_tables(meta_freshness, ("freshness", "latest_partition"))
    meta_freshness.add_argument("--schema", help="Schema name (overrides session default)")
    meta_freshness.add_argument("--project", help="Target MaxCompute project")
    meta_freshness.add_argument("--json", action="store_true", help="Output as JSON envelope")
    meta_freshness.set_defaults(handler=_handle_meta_freshness)

    register_table_reads(meta_subparsers, "meta")

    meta_partitions = _make_parser(meta_subparsers, "partitions", "meta.partitions", help="List partitions")
    meta_partitions.add_argument("table_name", help="Table name (schema.table or table)")
    meta_partitions.add_argument("--schema", help="Schema name (overrides session default)")
    meta_partitions.add_argument("--project", help="Target MaxCompute project")
    meta_partitions.add_argument("--partition-filter", help="One partition key equality, such as ds='20261126'")
    meta_partitions.add_argument("--cursor", help="Continuation from the same table and partition filter")
    meta_partitions.add_argument(
        "--limit", type=positive_int, default=100,
        help="Maximum partitions to return (default 100)",
    )
    meta_partitions.add_argument("--json", action="store_true", help="Output as JSON envelope")
    meta_partitions.set_defaults(handler=_handle_meta_partitions)

    meta_list_projects = _make_parser(meta_subparsers, "list-projects", "meta.list-projects", help="List accessible projects")
    meta_list_projects.add_argument("--json", action="store_true", help="Output as JSON envelope")
    meta_list_projects.set_defaults(handler=_handle_meta_list_projects)

    meta_list_schemas = _make_parser(meta_subparsers, "list-schemas", "meta.list-schemas", help="Report the namespace model and list visible schemas in a project")
    meta_list_schemas.add_argument("--project", help="Target MaxCompute project")
    meta_list_schemas.add_argument("--json", action="store_true", help="Output as JSON envelope")
    meta_list_schemas.set_defaults(handler=_handle_meta_list_schemas)
    for collection in (meta_list_projects, meta_list_schemas):
        collection.add_argument("--prefix", help="Filter by object-name prefix")
        collection.add_argument("--limit", type=positive_int, help="Maximum objects per page")
        collection.add_argument("--cursor", help="Continuation from the same collection and prefix")

    # Semantic metadata subcommands
    meta_semantic = _make_parser(meta_subparsers, "semantic", "meta.semantic", help="Semantic metadata management")
    meta_semantic_subparsers = _add_required_subparsers(
        meta_semantic,
        dest="semantic_command",
    )

    # semantic set
    semantic_set = _make_parser(meta_semantic_subparsers, "set", "meta.semantic.set", help="Set semantic metadata for a table")
    semantic_set.add_argument("table_name", help="Table name")
    semantic_set.add_argument("--project", help="Project that owns the semantic metadata")
    semantic_set.add_argument("--schema", help="Schema that owns the table")
    semantic_set.add_argument("--desc", "--description", dest="semantic_desc", help="Table description")
    semantic_set.add_argument("--use-cases", nargs="*", help="Use cases (space-separated)")
    semantic_set.add_argument("--sample-questions", nargs="*", help="Sample questions (space-separated)")
    add_annotation_options(semantic_set)
    semantic_set.add_argument("--json", action="store_true", help="Output as JSON envelope")
    semantic_set.set_defaults(handler=_handle_meta_semantic_set)

    # semantic get
    semantic_get = _make_parser(meta_semantic_subparsers, "get", "meta.semantic.get", help="Get semantic metadata for a table")
    semantic_get.add_argument("table_name", help="Table name")
    semantic_get.add_argument("--project", help="Project that owns the semantic metadata")
    semantic_get.add_argument("--schema", help="Schema that owns the table")
    semantic_get.add_argument("--json", action="store_true", help="Output as JSON envelope")
    semantic_get.set_defaults(handler=_handle_meta_semantic_get)

    # semantic list-missing
    semantic_list_missing = _make_parser(meta_semantic_subparsers, "list-missing", "meta.semantic.list-missing", help="List tables without semantic metadata")
    semantic_list_missing.add_argument("--project", help="Project to inspect")
    semantic_list_missing.add_argument("--schema", help="Limit the inspection to one schema")
    semantic_list_missing.add_argument("--json", action="store_true", help="Output as JSON envelope")
    semantic_list_missing.set_defaults(handler=_handle_meta_semantic_list_missing)

    semantic_clear = _make_parser(
        meta_semantic_subparsers,
        "clear",
        "meta.semantic.clear",
        help="Remove local semantic metadata for one table or an explicit scope",
    )
    semantic_clear.add_argument("table_name", nargs="?", help="Table name to clear")
    semantic_clear.add_argument(
        "--all",
        dest="all_semantics",
        action="store_true",
        help="Clear all semantic metadata in the current project (requires --force)",
    )
    semantic_clear.add_argument(
        "--schema",
        help="Limit --all to one schema, or select the table schema",
    )
    semantic_clear.add_argument("--project", help="Project that owns the semantic metadata")
    semantic_clear.add_argument(
        "--force",
        action="store_true",
        help="Confirm a bulk --all clear",
    )
    semantic_clear.add_argument("--json", action="store_true", help="Output as JSON envelope")
    semantic_clear.set_defaults(handler=_handle_meta_semantic_clear)

    cache_parser = _make_parser(
        meta_subparsers,
        "cache",
        "meta.cache",
        help="Manage the local metadata cache",
    )
    cache_subparsers = _add_required_subparsers(cache_parser, dest="cache_command")

    cache_build = _make_parser(cache_subparsers, "build", "meta.cache.build", help="Build the metadata cache")
    cache_build.add_argument("--project", help="Target MaxCompute project")
    cache_build.add_argument(
        "--schema",
        help="Target schema name (required when the project uses 3-tier namespaces)",
    )
    cache_build.add_argument(
        "--async",
        dest="async_mode",
        action="store_true",
        help="Deprecated compatibility flag; the build completes synchronously",
    )
    cache_build.add_argument("--json", action="store_true", help="Output as JSON envelope")
    cache_build.set_defaults(handler=_handle_cache_build, resolved_command="meta.cache.build")

    cache_status = _make_parser(cache_subparsers, "status", "meta.cache.status", help="Show cache statistics or build status")
    cache_status.add_argument("--project", help="Target MaxCompute project")
    status_scope = cache_status.add_mutually_exclusive_group()
    status_scope.add_argument("--schema", help="Target schema name")
    status_scope.add_argument(
        "--build-id",
        nargs="?",
        const="",
        metavar="ID",
        help="Show one build record by ID, or the latest for this project when no ID is supplied",
    )
    cache_status.add_argument("--json", action="store_true", help="Output as JSON envelope")
    cache_status.set_defaults(handler=_handle_cache_status, resolved_command="meta.cache.status")

    cache_clear = _make_parser(cache_subparsers, "clear", "meta.cache.clear", help="Clear cached metadata")
    cache_clear.add_argument("--project", help="Target MaxCompute project")
    cache_clear.add_argument("--schema", help="Target schema name")
    cache_clear.add_argument("--force", action="store_true", help="Confirm deletion (required to actually delete)")
    cache_clear.add_argument("--dry-run", dest="dry_run", action="store_true", help="Show what would be deleted without deleting")
    cache_clear.add_argument("--json", action="store_true", help="Output as JSON envelope")
    cache_clear.set_defaults(handler=_handle_cache_clear, resolved_command="meta.cache.clear")

    _add_native_security(meta_subparsers, "meta")
    _add_ops_command(meta_subparsers, "catalog", "meta.catalog", "catalog_details_get", "Read registered resources and packages")
    _add_ops_command(meta_subparsers, "environment", "meta.environment", "environment_get",
                     "Read network links, endpoints, and images in the current MaxC connection region")
    _add_ops_command(meta_subparsers, "resilience", "meta.resilience", "resilience_get",
                     "Read scoped cross-region replication and disaster recovery catalogs")
    _add_ops_command(meta_subparsers, "tenant-binding", "meta.tenant-binding", "tenant_binding_get",
                     "Read tenant bindings for an exact object or project")
    vector_index_plan = _make_parser(meta_subparsers, "vector-index-plan", "meta.vector-index-plan",
                                    help="Calculate an offline HGraph recommendation and SQL drafts")
    add_vector_options(vector_index_plan)
    vector_index_plan.set_defaults(handler=_handle_vector_index_plan)
    vector_index_plan.add_argument("--json", action="store_true", help="Emit the v2 JSON envelope")

    resources = _add_ops_write_commands(meta_subparsers, "meta")
    _add_project_commands(resources["meta.project"])
    _add_tenant_settings_commands(meta_subparsers)


def _add_tenant_settings_commands(parent):
    tenant = _make_parser(parent, "tenant", "meta.tenant", help="Manage current tenant configuration")
    tenant_commands = _add_required_subparsers(tenant, dest="tenant_command")
    settings = _make_parser(tenant_commands, "settings", "meta.tenant.settings", help="Read or set tenant settings")
    actions = _add_required_subparsers(settings, dest="tenant_settings_command")
    get = _make_parser(actions, "get", "meta.tenant.settings.get", help="Read one or all supported settings")
    keys_help = "Supported keys: " + ", ".join(TENANT_SETTING_KEYS)
    get.add_argument("key", nargs="?", choices=TENANT_SETTING_KEYS, help=f"Omit to read all. {keys_help}")
    get.add_argument("--json", action="store_true", help="Emit the v2 JSON envelope")
    get.set_defaults(handler=_handle_tenant_settings, maxc_contract=CommandContract(
        effects=lambda: [_manifest_effect("remote", "read", "maxcompute_tenant_settings")],
    ))
    set_command = _make_parser(actions, "set", "meta.tenant.settings.set",
                               help="Set a tenant setting and read the effective value back",
                               epilog="Enabling sql-ai-tuning also enables the SQL AI Tuning daily report. "
                                      "Risk acknowledgements are additional to --allow-write.\n"
                                      "Example after approval\n  maxc tenant settings set openStorage --enabled true --allow-write")
    set_command.add_argument("key", choices=TENANT_SETTING_KEYS, help=keys_help)
    set_command.add_argument("--enabled", required=True, choices=("true", "false"),
                             help="Desired boolean state: true or false")
    for key, flag in EXPOSURE_ACKNOWLEDGEMENTS.items():
        set_command.add_argument(f"--{flag.replace('_', '-')}", action="store_true",
                                 help=f"Confirm the exposure change when enabling {key}")
    set_command.add_argument("--json", action="store_true", help="Emit the v2 JSON envelope")
    set_command.set_defaults(handler=_handle_tenant_settings, maxc_contract=CommandContract(
        write_opt_in=True,
        effects=lambda: [_manifest_effect("remote", "data_mutation", "maxcompute_tenant_settings",
                                          agent_allowed=False, confirmation="exact tenant setting and value")],
    ))


def _handle_tenant_settings(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    if getattr(args, "stdin", False) or getattr(args, "file", None):
        raise ValidationError("Use --view raw with --file or --stdin and omit the setting key.")
    value = getattr(args, "enabled", None)
    ack = EXPOSURE_ACKNOWLEDGEMENTS.get(args.key)
    envelope = app.tenant_settings(args.key, None if value is None else value == "true",
                                   acknowledge_exposure=bool(ack and getattr(args, ack, False)))
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_vector_index_plan(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    from ..workflows.vector_recommendation import RecommendationError, recommend

    try:
        request = vector_request(args)
        result = recommend(request if request is not None else _structured_request(args, required=True))
    except (RecommendationError, OverflowError) as exc:
        raise ValidationError(f"Invalid HGraph inputs: {exc}") from exc
    _emit_envelope(Envelope(command="meta.vector-index-plan", status="success", data=result),
                   args=args, stdout=stdout, default_format="json")


def _handle_meta_list_tables(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    schema = getattr(args, "schema", None)
    envelope = app.meta_list_tables(
        schema=schema,
        project=args.project,
        limit=getattr(args, "limit", None),
        cursor=getattr(args, "cursor", None),
        prefix=args.prefix,
        table_type=args.table_type,
    )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="table")


def _handle_meta_list_functions(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    envelope = app.meta_list_functions(
        project=args.project, schema=args.schema, prefix=args.prefix, limit=args.limit, cursor=args.cursor,
    )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="table")


def _handle_meta_describe_function(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    envelope = app.meta_describe_function(args.function_name, project=args.project, schema=args.schema)
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="table")


def _handle_publish_function(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    envelope = app.meta_publish_function(
        args.function_name, project=args.publish_project, schema=args.schema, class_name=args.class_name,
        filename=args.file, sha256=args.sha256, dry_run=args.dry_run, allow_write=args.allow_write,
    )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_meta_describe(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    request = _table_request(args)
    if request is not None:
        if not args.batch_tables and (args.table_name or args.project or args.schema or args.full or args.metadata_only):
            raise ValidationError("Use the scope and sections from the batch request only.")
        _emit_envelope(app.meta_describe_batch(request), args=args, stdout=stdout, default_format="json")
        return
    if not args.table_name:
        raise ValidationError("Supply a table name or repeat --table with --project for a batch.")
    # When --json is used, always return full schema (agents need all columns)
    full = args.full or _is_json_mode(args)
    envelope = app.meta_describe(
        args.table_name,
        metadata_only=getattr(args, "metadata_only", False),
        full=full,
        project=args.project,
        schema=getattr(args, "schema", None),
    )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_meta_search(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    schema = getattr(args, "schema", None)
    envelope = app.meta_search(
        args.keyword,
        schema=schema,
        project=args.project,
        limit=getattr(args, "limit", 20),
        scope=args.scope,
        cursor=args.cursor,
    )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="table")


def _handle_meta_search_columns(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    schema = getattr(args, "schema", None)
    envelope = app.meta_search_columns(
        args.keyword,
        schema=schema,
        project=args.project,
        limit=getattr(args, "limit", 20),
    )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="table")


def _handle_meta_partition(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    envelope = app.meta_partition(
        args.table_name, args.partition, project=args.project, schema=args.schema,
    )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_meta_latest_partition(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    envelope = app.meta_latest_partition(
        args.table_name,
        project=args.project,
        schema=getattr(args, "schema", None),
    )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_meta_freshness(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    request = _table_request(args)
    if request is not None:
        if not args.batch_tables and (args.table_name or args.project or args.schema):
            raise ValidationError("Use the scope from the batch request only.")
        _emit_envelope(app.meta_freshness_batch(request), args=args, stdout=stdout, default_format="json")
        return
    if not args.table_name:
        raise ValidationError("Supply a table name or repeat --table with --project for a batch.")
    envelope = app.meta_freshness(
        args.table_name,
        project=args.project,
        schema=getattr(args, "schema", None),
    )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_meta_partitions(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    envelope = app.meta_partitions(
        args.table_name,
        project=args.project,
        limit=getattr(args, "limit", 100),
        schema=getattr(args, "schema", None),
        partition_filter=args.partition_filter,
        cursor=args.cursor,
    )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_meta_list_projects(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    from .detail_options import reject_unused

    reject_unused(args)
    if getattr(args, "file", None) or getattr(args, "stdin", False):
        raise ValidationError("Use --view inventory with --file or --stdin, or omit the file and use --prefix.")
    envelope = app.meta_list_projects(prefix=args.prefix, limit=args.limit, cursor=args.cursor)
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="table")


def _handle_meta_list_schemas(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    envelope = app.meta_list_schemas(project=args.project, prefix=args.prefix, limit=args.limit, cursor=args.cursor)
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="table")


def _handle_meta_semantic_set(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    """Handle semantic set command."""

    envelope = app.semantic_set(
        table_name=args.table_name,
        project=args.project,
        schema=args.schema,
        semantic_desc=args.semantic_desc,
        use_cases=args.use_cases,
        sample_questions=args.sample_questions,
        **annotation_fields(args),
    )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_meta_semantic_get(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    """Handle semantic get command."""
    envelope = app.semantic_get(
        table_name=args.table_name,
        project=args.project,
        schema=args.schema,
    )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_meta_semantic_list_missing(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    """Handle semantic list-missing command."""
    envelope = app.semantic_list_missing(project=args.project, schema=args.schema)
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_meta_semantic_clear(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    if bool(args.table_name) == bool(args.all_semantics):
        raise ValidationError(
            "Provide exactly one table name or --all.",
            suggestion="Use `semantic annotation clear <table> --allow-write` or `semantic annotation clear --all --force --allow-write`.",
        )
    if args.all_semantics and not args.force:
        raise ValidationError(
            "`semantic annotation clear --all` requires --force.",
            suggestion="Inspect the active project/schema, then add --force only if the bulk clear is intended.",
        )
    envelope = app.semantic_clear(
        table_name=args.table_name,
        schema_name=args.schema,
        project=args.project,
        all_semantics=args.all_semantics,
    )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_cache_build(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    """Build metadata through the same application path in every output mode."""
    import time

    is_json_mode = _is_json_mode(args)
    is_async_mode = getattr(args, "async_mode", False)
    schema_name = getattr(args, "schema", None)
    machine_output = is_json_mode or is_async_mode
    progress_stream = (
        (getattr(args, "stderr", None) or sys.stderr)
        if machine_output
        else stdout
    )
    last_progress_emit = 0.0

    def emit_progress(event: dict[str, Any]) -> None:
        nonlocal last_progress_emit
        event_type = str(event.get("type", ""))
        now = time.monotonic()
        if event_type == "listing_start":
            progress_stream.write("Fetching table list...\n")
            progress_stream.flush()
            return
        if event_type == "listing_complete":
            total = int(event.get("total_tables", 0))
            progress_stream.write(
                f"Discovered {total} table(s), starting cache build...\n"
            )
            progress_stream.flush()
            return
        if event_type == "progress":
            if now - last_progress_emit < 0.5:
                return
            last_progress_emit = now
            progress_stream.write(
                "\rProgress: {processed}/{total} tables processed "
                "(cached: {cached}, failed: {failed})".format(
                    processed=event.get("processed_tables", 0),
                    cached=event.get("cached_tables", 0),
                    total=event.get("total_tables", 0),
                    failed=event.get("failed_tables", 0),
                )
            )
            progress_stream.flush()
            return
        if event_type == "completed":
            progress_stream.write(
                "\rProgress: {processed}/{total} tables processed "
                "(cached: {cached}, failed: {failed})\n".format(
                    processed=event.get("processed_tables", 0),
                    cached=event.get("cached_tables", 0),
                    total=event.get("total_tables", 0),
                    failed=event.get("failed_tables", 0),
                )
            )
            progress_stream.flush()

    envelope = app.cache_build(
        project=args.project,
        schema_name=schema_name,
        async_mode=is_async_mode,
        progress_callback=emit_progress,
    )
    _emit_envelope(
        envelope,
        args=args,
        stdout=stdout,
        default_format="json" if machine_output else "table",
    )


def _handle_cache_status(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    if args.build_id is None:
        envelope = app.cache_status(project=args.project, schema_name=args.schema)
    else:
        envelope = app.cache_build_status(project=args.project, build_id=args.build_id or None)
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _handle_cache_clear(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    envelope = app.cache_clear(
        project=args.project,
        schema_name=getattr(args, 'schema', None),
        force=getattr(args, 'force', False),
        dry_run=getattr(args, 'dry_run', False),
    )
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")


def _add_project_commands(project):
    for command in ("meta.project.get", "meta.project.enable-schema"):
        _, summary = PROJECT_OPERATIONS[command]
        leaf = _make_parser(project, command.rsplit(".", 1)[1], command, help=summary)
        leaf.add_argument("--project", required=True, help="Target MaxCompute project")
        leaf.add_argument("--json", action="store_true", help="Output as JSON envelope")
        if command == "meta.project.enable-schema":
            leaf.add_argument("--confirm-project", required=True,
                              help="Repeat the exact project name to confirm the model upgrade")
        else:
            leaf.add_argument("--verbose", action="store_true", help="Read all project sections via GetProject")
            leaf.add_argument("--section", action="append",
                              choices=("basic", "properties", "security", "ip-whitelist", "administrators"),
                              help="Return only selected GetProject sections. Repeat for multiple sections.")
            leaf.add_argument("--key", help="Project property to read")
        leaf.set_defaults(handler=_handle_native_project, resolved_command=command)
    _add_ops_command(project, "users", "meta.project.users", "project_users_list",
                     "List project users by name or include source member details")
    _add_ops_command(project, "user", "meta.project.user", "project_controls_get",
                     "Read one project user by source user ID").set_defaults(request_section="user")
    _add_ops_command(project, "controls", "meta.project.controls", "project_controls_get",
                     "Read project properties, network controls, inventory, and external projects")


def _handle_native_project(app: MaxCApp, args: argparse.Namespace, stdout: TextIO) -> None:
    if getattr(args, "verbose", False) or getattr(args, "section", None):
        if args.key is not None or (args.verbose and args.section):
            raise ValidationError("Use --key, --verbose or repeated --section separately.")
        request = {"project": args.project}
        if args.section:
            request["sections"] = args.section
        envelope = app.ops_read(args.resolved_command, "project_snapshot_get", request)
        _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")
        return
    options = {name: getattr(args, name) for name in ("key", "value", "description", "confirm_project") if hasattr(args, name)}
    envelope = app.native_project(args.resolved_command, args.project, **options)
    _emit_envelope(envelope, args=args, stdout=stdout, default_format="json")
