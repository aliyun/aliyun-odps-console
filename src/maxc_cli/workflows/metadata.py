"""Metadata operations."""

from datetime import datetime, timezone
from time import monotonic
from typing import Any

from ..config import (
    TableDefinition,
)
from ..contracts.function_metadata import function_cursor, function_offset
from ..contracts.metadata_request import metadata_request
from ..contracts.pagination import collection_cursor, collection_offset
from ..contracts.values import parse_time_value
from ..exceptions import (
    MaxCError,
    TwoTierNamespaceError,
    ValidationError,
)
from ..models import (
    AgentHints,
    Envelope,
    action,
)
from ..sql.statements import quote_table_name


def _cache_age_seconds(self, updated_at: 'str | None') -> 'int | None':
    if not updated_at:
        return None
    parsed = parse_time_value(updated_at)
    if parsed is None:
        return None
    return max(int((datetime.now(timezone.utc) - parsed).total_seconds()), 0)


def _cache_metadata(
    self,
    *,
    project: 'str',
    source: 'str',
    query_time_ms: 'int | None' = None,
    schema_name: 'str | None' = None,
) -> 'dict[str, Any]':
    cache_stats = self.cache.get_cache_stats(project, schema_name)
    cache_age_seconds = self._cache_age_seconds(cache_stats.get("newest"))
    metadata: dict[str, Any] = {
        "project": project,
        "source": source,
        "cache_available": cache_stats["table_count"] > 0,
        "cache_age_seconds": cache_age_seconds,
        "cache_stale": bool(cache_age_seconds is not None and cache_age_seconds > 3600),
        "refresh_command": "meta cache build",
    }
    if query_time_ms is not None:
        metadata["query_time_ms"] = query_time_ms
    return metadata


def meta_list_functions(
    self,
    *,
    schema: 'str | None' = None,
    project: 'str | None' = None,
    prefix: 'str | None' = None,
    limit: int = 50,
    cursor: 'str | None' = None,
) -> Envelope:
    if type(limit) is not int or not 1 <= limit <= 1000:
        raise ValidationError("Function list limit must be between 1 and 1000.")
    target_project = project or self.config.default_project
    effective_schema = schema or self.config.default_schema
    offset = function_offset(cursor, project=target_project, schema=effective_schema, prefix=prefix)
    rows, has_more = self.backend.list_functions(
        project=target_project, schema=effective_schema, prefix=prefix, limit=limit, offset=offset,
    )
    data = {
        "functions": [dict(row, project=target_project, schema_name=effective_schema) for row in rows],
        "pagination": {
            "returned_count": len(rows),
            "has_more": has_more,
            "limit": limit,
            "offset": offset,
            "next_cursor": function_cursor(
                offset + len(rows), project=target_project, schema=effective_schema, prefix=prefix,
            ) if has_more else None,
        },
    }
    metadata = {"project": target_project, "schema": effective_schema, "prefix": prefix}
    envelope = Envelope(
        command="meta.list-functions", status="success", data=data, metadata=metadata,
        agent_hints=AgentHints(warnings=[
            "Catalog pages are live and not a snapshot; registrations can change between calls.",
            "Function aliases are metadata names, not SQL-qualified references. Verify namespace settings before constructing SQL.",
        ]),
    )
    self.log(envelope.command, envelope.status, metadata)
    return envelope


def meta_describe_function(
    self,
    function_name: str,
    *,
    schema: 'str | None' = None,
    project: 'str | None' = None,
) -> Envelope:
    if not function_name or any(char.isspace() or char in ".:/\\" for char in function_name):
        raise ValidationError(
            "Pass a bare registered function alias.",
            suggestion="Select the function's project and schema with --project and --schema.",
        )
    target_project = project or self.config.default_project
    effective_schema = schema or self.config.default_schema
    detail = self.backend.describe_function(function_name, project=target_project, schema=effective_schema)
    detail = dict(detail, project=target_project, schema_name=effective_schema)
    metadata = {"project": target_project, "schema": effective_schema}
    envelope = Envelope(
        command="meta.describe-function", status="success", data={"function": detail}, metadata=metadata,
        agent_hints=AgentHints(warnings=[
            "Registration metadata does not establish the input/output signature or runtime version. Use the function owner's documentation or verified user context; do not infer them from class or resource names.",
            "Metadata Read and SQL Execute are separate permissions. A failed describe is not proof that an already-known function cannot be executed.",
        ]),
    )
    self.log(envelope.command, envelope.status, metadata)
    return envelope


def meta_list_tables(
    self,
    *,
    schema: 'str | None' = None,
    project: 'str | None' = None,
    limit: 'int | None' = None,
    cursor: 'str | None' = None,
    prefix: 'str | None' = None,
    table_type: 'str | None' = None,
) -> 'Envelope':
    started = monotonic()
    target_project = project or self.config.default_project
    effective_schema = schema or self.config.default_schema
    namespace_model = "3-tier" if effective_schema else "unknown"
    namespace_warnings: list[str] = []

    # A missing schema argument does not prove that the project is 2-tier.
    # Schema-enabled projects also default to the ``default`` schema when
    # callers omit --schema. Probe the schema API so the response does not
    # mislabel those projects or emit unsafe bare qualified names.
    if effective_schema is None:
        try:
            schemas = self.backend.list_schemas(project=target_project)
        except TwoTierNamespaceError:
            # This subtype is emitted only when MaxCompute explicitly says
            # that the project is not using the 3-tier namespace model.
            namespace_model = "2-tier"
        except Exception:
            # Permission, network, and unsupported backend failures are not
            # evidence of a 2-tier namespace. Keep listing tables, but mark
            # the namespace as unresolved instead of guessing.
            namespace_warnings.append(
                "Could not verify the project's namespace model. Run "
                "`maxc meta list-schemas --project "
                f"{target_project} --json` and inspect its envelope before "
                "choosing a table-name shape."
            )
        else:
            namespace_model = "3-tier"
            schema_names = {
                str(item.get("name"))
                for item in schemas
                if isinstance(item, dict) and item.get("name")
            }
            if "default" in schema_names:
                effective_schema = "default"
            else:
                namespace_warnings.append(
                    "The project uses 3-tier namespaces, but no active "
                    "schema was resolved. Pass `--schema <name>` before "
                    "using a returned table name."
                )

    # Decode cursor (offset token, mirrors cli.py pagination scheme)
    filtered = prefix is not None or table_type is not None
    scope = ["meta.list-tables", target_project, effective_schema, prefix, table_type]
    offset = 0
    if filtered:
        offset = collection_offset(cursor, scope)
        limit = 50 if limit is None else limit
    elif cursor:
        try:
            offset = max(0, int(cursor))
        except (TypeError, ValueError):
            raise ValidationError(
                f"Invalid --cursor value: {cursor!r}",
                suggestion="Pass the `next_cursor` value returned by the previous call.",
            )

    # Try the cache only when its schema key can be resolved exactly. The
    # cache stores 2-tier tables under the legacy ``default`` key; passing
    # None would mix every cached schema and recreate ambiguous bare names.
    cache_schema = effective_schema
    if namespace_model == "2-tier":
        cache_schema = "default"
    use_cache = cache_schema is not None and not filtered
    cached_tables = (
        self.cache.get_all_cached_tables(target_project, schema_name=cache_schema)
        if use_cache
        else []
    )

    has_more = False
    next_cursor: str | None = None

    if cached_tables:
        # Use cached data (returns list of dicts)
        window = cached_tables[offset:]
        if limit is not None:
            has_more = len(window) > limit
            window = window[:limit]
        tables = window
        source = "cache"
        rows = [
            {
                "table_name": table.get("table_name"),
                "schema_name": effective_schema if namespace_model == "3-tier" else None,
                "qualified_name": (
                    f"{effective_schema}.{table.get('table_name')}"
                    if effective_schema
                    else table.get("table_name") if namespace_model == "2-tier" else None
                ),
                "table_type": table.get("table_type", "TABLE"),
                "description": table.get("description"),
                "partition_columns": [
                    c.get("name") if isinstance(c, dict) else str(c)
                    for c in table.get("partition_columns", table.get("partitions", [])) or []
                ],
            }
            for table in tables
        ]
    else:
        # Cache miss — fall back to live backend query (now paginated)
        filters = {}
        if prefix is not None:
            filters["prefix"] = prefix
        if table_type == "materialized-view":
            filters["table_type"] = "MATERIALIZED_VIEW"
        elif table_type is not None:
            raise ValidationError("Unsupported table type.")
        live_tables, has_more = self.backend.list_tables(
            schema=effective_schema,
            project=target_project,
            limit=limit,
            offset=offset,
            **filters,
        )
        source = "backend"
        rows = [
            {
                "table_name": t.name,
                "schema_name": effective_schema if namespace_model == "3-tier" else None,
                "qualified_name": (
                    f"{effective_schema}.{t.name}"
                    if effective_schema
                    else t.name if namespace_model == "2-tier" else None
                ),
                "table_type": filters.get("table_type") or t.table_type or "TABLE",
                "description": t.description,
                "partition_columns": [c.name for c in (t.partition_columns or [])],
            }
            for t in live_tables
        ]

    if has_more and limit is not None:
        next_cursor = collection_cursor(offset + limit, scope) if filtered else str(offset + limit)

    metadata = self._cache_metadata(
        project=target_project,
        source=source,
        query_time_ms=int((monotonic() - started) * 1000),
    )

    schema_label = effective_schema
    metadata["metadata_complete"] = False
    insights = [f"Table list served from {source}."]
    if rows:
        insights.append(
            "List results are summaries. Empty partition_columns, descriptions and default table types "
            "are not verified. Use catalog table describe for the requested table before reporting details."
        )
    if namespace_model == "3-tier" and effective_schema:
        insights.append(f"Use schema-qualified names in SQL: `{schema_label}.<table_name>`")
    elif namespace_model == "3-tier":
        insights.append("Project uses 3-tier namespaces; pass --schema before using a table name.")
    elif namespace_model == "2-tier":
        insights.append("Project uses 2-tier namespaces; use unqualified table names in the current project.")
    else:
        insights.append("Project namespace model is unresolved; do not assume a 2-tier or 3-tier table-name shape.")

    data = {
        "tables": rows,
        "total": len(rows),
        "schema": schema_label,
        "namespace_model": namespace_model,
        "has_more": has_more,
        "next_cursor": next_cursor,
        "limit": limit,
        "offset": offset,
    }
    if namespace_model == "unknown" or (namespace_model == "3-tier" and not effective_schema):
        next_actions = [action("meta.list-schemas", data=data, metadata=metadata)]
    else:
        next_actions = [
            action("meta.describe", data=data, metadata=metadata),
            action("data.sample", data=data, metadata=metadata),
        ]

    envelope = Envelope(
        command="meta.list-tables",
        status="success",
        data=data,
        metadata=metadata,
        agent_hints=AgentHints(
            actions=next_actions,
            insights=insights,
            warnings=namespace_warnings,
        ),
    )
    self.log("meta.list-tables", envelope.status, envelope.metadata)
    return envelope


def _resolve_table_scope(
    self,
    table_name: 'str',
    *,
    project: 'str | None' = None,
    schema: 'str | None' = None,
) -> 'tuple[str, str | None, str, str, str]':
    """Resolve one table reference into backend and cache coordinates.

    The backend needs an unqualified table plus independent project/schema
    arguments, while the local cache always uses a schema key (``default``
    for two-tier projects). Keeping those representations separate avoids
    sending ``sales.orders`` as a literal table name to PyODPS and avoids
    looking up a cross-schema table in the active schema's cache row.
    """
    value = table_name.strip()
    quote_table_name(value)
    parts = value.split(".")
    explicit_project = (project or "").strip() or None
    explicit_schema = (schema or "").strip() or None
    target_project = (explicit_project or self.config.default_project or "").strip()
    target_schema = (
        explicit_schema or (self.config.default_schema or "").strip() or None
    )
    target_table = parts[-1]
    explicit_project_qualification = False

    if len(parts) < 3 and not target_project:
        raise ValidationError(
            "Table metadata requires an active project.",
            suggestion=(
                "Pass --project or set an explicit project with `session set "
                "--project <project>`."
            ),
        )

    def probe_namespace() -> 'tuple[str, set[str]]':
        try:
            schemas = self.backend.list_schemas(project=target_project)
        except TwoTierNamespaceError:
            return "2-tier", set()
        except Exception as exc:
            raise ValidationError(
                f"Could not verify the namespace model for project `{target_project}`.",
                suggestion=(
                    "Run `maxc meta list-schemas --project "
                    f"{target_project} --json`, then pass an explicit "
                    "--project/--schema instead of relying on a two-part name."
                ),
            ) from exc
        return (
            "3-tier",
            {
                str(item.get("name"))
                for item in schemas
                if isinstance(item, dict) and item.get("name")
            },
        )

    if len(parts) == 3:
        parsed_project, parsed_schema, target_table = parts
        if project and parsed_project != project:
            raise ValidationError(
                "The table project conflicts with --project.",
                suggestion="Use one verified project identity for the metadata operation.",
            )
        if schema and parsed_schema != schema:
            raise ValidationError(
                "The table schema conflicts with --schema.",
                suggestion="Use one verified schema identity for the metadata operation.",
            )
        target_project = parsed_project
        target_schema = parsed_schema
    elif len(parts) == 2:
        qualifier, target_table = parts
        if explicit_schema is not None:
            if qualifier != explicit_schema:
                raise ValidationError(
                    "The table schema conflicts with --schema.",
                    suggestion="Use one verified schema identity for the metadata operation.",
                )
            target_schema = explicit_schema
        elif explicit_project is not None and qualifier == explicit_project:
            # Preserve the established two-tier ``project.table`` form.
            target_schema = None
            explicit_project_qualification = True
        elif explicit_project is not None:
            # --project fixes the project coordinate, so the remaining
            # qualifier can only be the schema coordinate. The backend
            # will validate whether that schema exists.
            target_schema = qualifier
        else:
            namespace_model, schema_names = probe_namespace()
            if namespace_model == "2-tier":
                if qualifier == target_project:
                    target_schema = None
                    explicit_project_qualification = True
                else:
                    raise ValidationError(
                        f"Two-part table name `{value}` is ambiguous in a 2-tier project.",
                        suggestion=(
                            f"Pass `--project {qualifier}` if `{qualifier}` is a project, "
                            "or use the unqualified table name for the active project."
                        ),
                    )
                schema_names = set()
                # The namespace has been fully resolved as project.table.
                # Skip the 3-tier schema validation below.
                namespace_model = "2-tier-resolved"
            if schema_names and qualifier not in schema_names:
                raise ValidationError(
                    f"Schema `{qualifier}` was not returned for project `{target_project}`.",
                    suggestion=(
                        f"Run `maxc meta list-schemas --project {target_project} "
                        "--json` and use an exact returned schema name."
                    ),
                )
            if namespace_model != "2-tier-resolved":
                target_schema = qualifier
    if not target_project:
        raise ValidationError(
            "Table metadata requires an active project.",
            suggestion="Pass --project or set an explicit project with `session set --project <project>`.",
        )

    cache_schema = target_schema or "default"
    if target_schema:
        qualified_name = f"{target_schema}.{target_table}"
    elif explicit_project_qualification:
        qualified_name = f"{target_project}.{target_table}"
    else:
        qualified_name = target_table
    return target_project, target_schema, cache_schema, target_table, qualified_name


def meta_describe(
    self,
    table_name: 'str',
    full: 'bool' = False,
    project: 'str | None' = None,
    *,
    schema: 'str | None' = None,
    metadata_only: bool = False,
) -> 'Envelope':
    started = monotonic()
    (
        target_project,
        effective_schema,
        cache_schema,
        target_table,
        qualified_name,
    ) = self._resolve_table_scope(table_name, project=project, schema=schema)

    if metadata_only:
        table = self.backend.describe_table_metadata(
            target_table, project=target_project, schema=effective_schema,
        )
        payload = {
            "table_name": table.name,
            "schema_name": effective_schema,
            "project": target_project,
            "columns": [{"name": c.name, "type": c.type} for c in table.columns],
            "partition_columns": [{"name": c.name, "type": c.type} for c in table.partition_columns or []],
            "has_more_columns": False,
        }
        envelope = Envelope(command="meta.describe", status="success", data=payload,
                            metadata={"source": "live", "metadata_only": True})
        self.log("meta.describe", envelope.status, envelope.metadata)
        return envelope

    # Try to get from cache first
    cached_table = self.cache.get_cached_table(
        target_project,
        target_table,
        schema_name=cache_schema,
    )

    if cached_table:
        # Use cached metadata for schema, fetch sample rows from API
        from ..config import TableColumn, TableDefinition

        # Build TableDefinition from cache
        columns = [
            TableColumn(name=c["name"], type=c["type"], comment=c.get("comment", ""))
            for c in cached_table.get("columns", [])
        ]
        partition_columns = [
            TableColumn(name=p, type="string", comment="")
            for p in cached_table.get("partitions", [])
        ]

        table = TableDefinition(
            name=target_table,
            description=cached_table.get("description", ""),
            columns=columns,
            sample_rows=[],  # Will fetch from API if needed
            partitions=[],  # Will fetch from API if needed
            partition_columns=partition_columns,
            owner=cached_table.get("owner"),
            size_bytes=cached_table.get("size_bytes"),
            table_type="TABLE",
        )
        source = "cache"

        warnings = []
        # Optionally fetch additional metadata from API (description, owner, size, sample rows, partitions)
        try:
            api_table = self.backend.describe_table(
                target_table, project=target_project, schema=effective_schema,
            )
            # Update with API data (API has priority over cache for these fields)
            table.description = api_table.description or table.description
            table.owner = api_table.owner or table.owner
            table.size_bytes = api_table.size_bytes or table.size_bytes
            table.created_at = api_table.created_at
            table.updated_at = api_table.updated_at
            table.table_type = api_table.table_type or table.table_type
            table.sample_rows = api_table.sample_rows
            table.partitions = api_table.partitions
            # The cache writes partition column *names* with no type info, so
            # the live API is the only source of truth for partition_columns.
            if api_table.partition_columns:
                table.partition_columns = api_table.partition_columns
        except Exception:
            # If API fails, still return cached schema
            warnings.append("Backend API unavailable, showing cached schema only")
    else:
        # Fall back to live API
        table = self.backend.describe_table(
            target_table, project=target_project, schema=effective_schema,
        )
        source = "live"
        warnings = []

    # Get semantic metadata from cache
    semantic = self.cache.get_semantic(
        project=target_project,
        table_name=target_table,
        schema_name=cache_schema,
    )

    if not semantic:
        warnings.append(
            "Missing semantic metadata. Agent should generate it using its own LLM and save with: maxc semantic annotation set"
        )

    payload = self._table_payload(table, full=full)
    payload["table_name"] = target_table
    payload["qualified_name"] = qualified_name
    payload["schema_name"] = effective_schema

    # Add hint about --full flag in summary mode
    if not full and payload.get("has_more_columns"):
        warnings.append(
            f"Showing first 10 columns only. Use --full to see all {payload['column_count']} columns."
        )

    # Add semantic information to the payload
    payload["semantic"] = semantic

    meta_metadata = {
            "project": target_project,
            "schema": effective_schema,
            "source": source,
            "query_time_ms": int((monotonic() - started) * 1000) if source == "live" else None,
        }
    envelope = Envelope(
        command="meta.describe",
        status="success",
        data=payload,
        metadata=meta_metadata,
        agent_hints=AgentHints(
            actions=[
                action("data.sample", data=payload, metadata=meta_metadata),
                action("data.profile", data=payload, metadata=meta_metadata),
                action("query", data=payload, metadata=meta_metadata),
            ],
            warnings=warnings,
        ),
    )
    self.log("meta.describe", envelope.status, envelope.metadata)
    return envelope


def meta_describe_batch(self, request):
    targets, sections = metadata_request(request, sections=("properties", "structure", "definition"))
    items = []
    for target in targets:
        entry = {"target": target, "sections": {}, "errors": {}}
        project, schema, name = target["project"], target["schema"], target["name"]
        if target["kind"] == "project":
            try:
                if "properties" in sections:
                    entry["sections"]["properties"] = self.backend.describe_project(project)
            except MaxCError as exc:
                entry["errors"]["properties"] = exc.to_payload().to_dict()
            for key in set(sections) - {"properties"}:
                entry["errors"][key] = {"code": "SECTION_UNAVAILABLE"}
        else:
            requested = [key for key in sections if key != "definition"]
            if requested:
                try:
                    table = self.backend.describe_table_metadata(name, project=project, schema=schema)
                    payload = self._table_payload(table, full=True)
                    for key in requested:
                        fields = ("columns", "partition_columns") if key == "structure" else (
                            "description", "owner", "size_bytes", "table_type", "created_at", "updated_at",
                            "last_metadata_modified_at",
                        )
                        entry["sections"][key] = {field: payload[field] for field in fields if field in payload}
                except MaxCError as exc:
                    for key in requested:
                        entry["errors"][key] = exc.to_payload().to_dict()
            if "definition" in sections:
                try:
                    entry["sections"]["definition"] = self.backend.describe_table_definition(
                        name, project=project, schema=schema,
                    )
                except MaxCError as exc:
                    entry["errors"]["definition"] = exc.to_payload().to_dict()
        items.append(entry)
    return self._metadata_batch_envelope("meta.describe", items)


def _metadata_batch_envelope(self, command, items):
    data = {"items": items, "complete": all(not item["errors"] for item in items)}
    envelope = Envelope(command=command, status="success", data=data, metadata={"source": "live"})
    self.log(command, envelope.status, envelope.metadata)
    return envelope


def meta_search(
    self,
    keyword: 'str',
    *,
    schema: 'str | None' = None,
    project: 'str | None' = None,
    limit: 'int | None' = None,
    scope: 'str | None' = None,
    cursor: 'str | None' = None,
) -> 'Envelope':
    if scope is not None or cursor is not None:
        scope = scope or "project"
        if scope == "visible-projects":
            if project is not None or schema is not None:
                raise ValidationError("--scope visible-projects cannot be combined with --project or --schema.")
        elif scope == "project":
            project = project or self.config.default_project
            if not project:
                raise ValidationError("Project-scoped search requires a project.")
        else:
            raise ValidationError("Unknown Catalog search scope.")
        limit = 20 if limit is None else limit
        rows, next_cursor = self.backend.catalog_search_page(
            keyword, project=project, schema=schema, limit=limit, cursor=cursor,
        )
        metadata = {"source": "catalog", "project": project, "schema": schema}
        envelope = Envelope(
            command="meta.search", status="success",
            data={"keyword": keyword, "scope": scope, "matches": rows, "limit": limit,
                  "has_more": next_cursor is not None, "next_cursor": next_cursor},
            metadata=metadata,
        )
        self.log("meta.search", envelope.status, metadata)
        return envelope
    started = monotonic()
    target_project = project or self.config.default_project
    effective_schema = schema or self.config.default_schema
    namespace_model = "3-tier" if effective_schema else "unknown"
    if effective_schema is None:
        try:
            self.backend.list_schemas(project=target_project)
        except TwoTierNamespaceError:
            namespace_model = "2-tier"
        except Exception:
            namespace_model = "unknown"
        else:
            namespace_model = "3-tier"

    # Priority: Catalog API → cache → live scan
    matches: list[dict[str, Any]] = []
    source = "live"
    catalog_available = False

    # Empty keyword is not a search — skip Catalog API (which would
    # return a random page of tables) and go straight to list-tables.
    use_catalog = bool(keyword and keyword.strip())

    if use_catalog and self.backend is not None:
        catalog_matches = self.backend.catalog_search_tables(
            keyword, schema=effective_schema, project=target_project,
        )
        if catalog_matches is not None:
            matches = catalog_matches
            source = "catalog"
            catalog_available = True

    if not catalog_available:
        cached_tables = self.cache.get_all_cached_tables(
            target_project,
            schema_name=(
                "default"
                if namespace_model == "2-tier" and effective_schema is None
                else effective_schema
            ),
        )
        if cached_tables:
            matches = self._search_in_cache(
                keyword,
                cached_tables,
                namespace_model=namespace_model,
            )
            source = "cache"
        else:
            matches = self.backend.search_tables(
                keyword,
                schema=effective_schema,
                project=target_project,
            )
            source = "live"

    matches = self._normalize_table_matches(
        matches,
        namespace_model=namespace_model,
        schema=effective_schema,
    )

    original_total = len(matches)
    truncated = False
    if limit is not None and len(matches) > limit:
        matches = matches[:limit]
        truncated = True

    search_data = {
        "keyword": keyword,
        "matches": matches,
        "total": original_total,
        "has_more": truncated,
        "limit": limit,
        "truncated": truncated,
        "namespace_model": namespace_model,
    }
    search_metadata = self._cache_metadata(
            project=target_project,
            source=source,
            query_time_ms=int((monotonic() - started) * 1000) if source in ("live", "catalog") else None,
            schema_name=effective_schema,
        )
    if effective_schema:
        search_metadata["schema"] = effective_schema
    if namespace_model == "unknown":
        search_actions = [
            action("meta.list-schemas", data=search_data, metadata=search_metadata)
        ]
        search_warnings = [
            "The project namespace model could not be verified; inspect schemas before choosing a table-name shape."
        ]
    else:
        search_actions = [
            action("meta.describe", data=search_data, metadata=search_metadata),
            action("data.sample", data=search_data, metadata=search_metadata),
        ]
        search_warnings = []
    if source != "catalog" and not cached_tables:
        search_warnings.append(
            "No metadata cache was used. Run `maxc catalog cache build` to speed up future lookups."
        )
    envelope = Envelope(
        command="meta.search",
        status="success",
        data=search_data,
        metadata=search_metadata,
        agent_hints=AgentHints(
            actions=search_actions,
            warnings=search_warnings,
        ),
    )
    self.log("meta.search", envelope.status, envelope.metadata)
    return envelope


def meta_search_columns(
    self,
    keyword: 'str',
    *,
    schema: 'str | None' = None,
    project: 'str | None' = None,
    limit: 'int | None' = None,
) -> 'Envelope':
    started = monotonic()
    target_project = project or self.config.default_project
    effective_schema = schema or self.config.default_schema
    namespace_model = "3-tier" if effective_schema else "unknown"
    if effective_schema is None:
        try:
            self.backend.list_schemas(project=target_project)
        except TwoTierNamespaceError:
            namespace_model = "2-tier"
        except Exception:
            namespace_model = "unknown"
        else:
            namespace_model = "3-tier"
    cached_tables = self.cache.get_all_cached_tables(
        target_project,
        schema_name=(
            "default"
            if namespace_model == "2-tier" and effective_schema is None
            else effective_schema
        ),
    )
    if cached_tables:
        matches = self._search_columns_in_cache(
            keyword,
            cached_tables,
            namespace_model=namespace_model,
        )
        source = "cache"
        warnings: list[str] = []
    else:
        # search-columns without cache iterates all tables client-side,
        # which is extremely slow (N API calls for N tables).  Return
        # empty results with a strong warning instead of silently
        # timing out or returning partial results.
        matches = []
        source = "cache_required"
        warnings = [
            "Column search requires a metadata cache. "
            "Run `maxc catalog cache build` first, then retry `maxc catalog column search`.",
        ]

    original_total = len(matches)
    truncated = False
    if limit is not None and len(matches) > limit:
        matches = matches[:limit]
        truncated = True

    sc_data = {
        "keyword": keyword,
        "matches": matches,
        "total": original_total,
        "has_more": truncated,
        "limit": limit,
        "truncated": truncated,
        "namespace_model": namespace_model,
    }
    sc_metadata = self._cache_metadata(
            project=target_project,
            source=source,
            query_time_ms=int((monotonic() - started) * 1000) if source not in ("cache", "cache_required") else None,
            schema_name=effective_schema,
        )
    if effective_schema:
        sc_metadata["schema"] = effective_schema
    if namespace_model == "unknown":
        column_actions = [
            action("meta.list-schemas", data=sc_data, metadata=sc_metadata)
        ]
        warnings.append(
            "The project namespace model could not be verified; inspect schemas before choosing a table-name shape."
        )
    else:
        column_actions = [
            action("meta.describe", data=sc_data, metadata=sc_metadata),
            action("meta.search", data=sc_data, metadata=sc_metadata),
        ]
    envelope = Envelope(
        command="meta.search-columns",
        status="success",
        data=sc_data,
        metadata=sc_metadata,
        agent_hints=AgentHints(
            actions=column_actions,
            warnings=warnings,
        ),
    )
    self.log("meta.search-columns", envelope.status, envelope.metadata)
    return envelope


def _search_in_cache(
    self,
    keyword: 'str',
    cached_tables: 'list[dict]',
    *,
    namespace_model: 'str' = "unknown",
) -> 'list[dict]':
    """Search tables in cache."""
    tokens = [t.lower() for t in keyword.split() if t.strip()] or [keyword.lower()]
    matches = []
    for table in cached_tables:
        score = 0
        matched_columns = []
        searchable = f"{table['table_name']} {table.get('description', '')}".lower()
        for token in tokens:
            if token in searchable:
                score += 5
            for col in table.get("columns", []):
                text = f"{col.get('name', '')} {col.get('comment', '')}".lower()
                if token in text:
                    score += 2
                    matched_columns.append(col["name"])
        if score:
            schema_name = (
                None if namespace_model == "2-tier" else table.get("schema_name")
            )
            matches.append({
                "table_name": table["table_name"],
                "schema_name": schema_name,
                "qualified_name": (
                    f"{schema_name}.{table['table_name']}"
                    if schema_name
                    else table["table_name"]
                ),
                "description": table.get("description"),
                "score": score,
                "matched_columns": list(set(matched_columns))[:5],
            })
    return sorted(matches, key=lambda x: -x["score"])[:20]


def _search_columns_in_cache(
    self,
    keyword: 'str',
    cached_tables: 'list[dict]',
    *,
    namespace_model: 'str' = "unknown",
) -> 'list[dict]':
    """Search columns in cache."""
    tokens = [t.lower() for t in keyword.split() if t.strip()] or [keyword.lower()]
    matches = []
    for table in cached_tables:
        for col in table.get("columns", []):
            text = f"{col.get('name', '')} {col.get('comment', '')}".lower()
            score = sum(2 for token in tokens if token in text)
            if score:
                schema_name = (
                    None if namespace_model == "2-tier" else table.get("schema_name")
                )
                matches.append({
                    "table_name": table["table_name"],
                    "schema_name": schema_name,
                    "qualified_name": (
                        f"{schema_name}.{table['table_name']}"
                        if schema_name
                        else table["table_name"]
                    ),
                    "column_name": col["name"],
                    "column_type": col.get("type"),
                    "column_comment": col.get("comment"),
                    "score": score,
                })
    return sorted(matches, key=lambda x: -x["score"])[:50]


def _normalize_table_matches(
    self,
    matches: 'list[dict[str, Any]]',
    *,
    namespace_model: 'str',
    schema: 'str | None',
) -> 'list[dict[str, Any]]':
    """Give every discovery match one explicit, non-invented identity."""
    normalized: list[dict[str, Any]] = []
    for raw in matches:
        item = dict(raw)
        table_name = item.get("table_name") or item.get("name")
        if not table_name:
            continue
        schema_name = item.get("schema_name") or item.get("schema") or schema
        if namespace_model == "2-tier":
            schema_name = None
            qualified_name = str(table_name)
        elif namespace_model == "3-tier" and schema_name:
            qualified_name = f"{schema_name}.{table_name}"
        else:
            # Unknown namespace is evidence that qualification has not yet
            # been established. Do not turn the cache's internal `default`
            # sentinel into a claimed public schema identity.
            schema_name = None
            qualified_name = None
        item["table_name"] = str(table_name)
        item["schema_name"] = schema_name
        item["qualified_name"] = qualified_name
        if "description" not in item and "comment" in item:
            item["description"] = item.get("comment")
        normalized.append(item)
    return normalized


def meta_partition(self, table_name, partition, *, project=None, schema=None):
    target_project, effective_schema, _, target_table, qualified_name = self._resolve_table_scope(
        table_name, project=project, schema=schema,
    )
    payload = self.backend.partition_metadata(
        target_table, partition, project=target_project, schema=effective_schema,
    )
    envelope = Envelope(
        command="meta.partition",
        status="success",
        data={**payload, "table_name": target_table, "qualified_name": qualified_name},
        metadata={"project": target_project, "schema": effective_schema},
    )
    self.log(envelope.command, envelope.status, envelope.metadata)
    return envelope


def meta_latest_partition(
    self,
    table_name: 'str',
    project: 'str | None' = None,
    *,
    schema: 'str | None' = None,
) -> 'Envelope':
    (
        target_project,
        effective_schema,
        _cache_schema,
        target_table,
        qualified_name,
    ) = self._resolve_table_scope(table_name, project=project, schema=schema)
    payload, warnings = self.backend.latest_partition_info(
        target_table, project=target_project, schema=effective_schema,
    )
    payload = dict(payload)
    payload.update(
        {
            "table_name": target_table,
            "schema_name": effective_schema,
            "qualified_name": qualified_name,
        }
    )
    lp_metadata = {"project": target_project, "schema": effective_schema}
    if payload.get("has_partitions"):
        lp_actions = [
            action("meta.freshness", data=payload, metadata=lp_metadata),
            action("data.sample", data=payload, metadata=lp_metadata),
            action("query", data=payload, metadata=lp_metadata),
        ]
    else:
        lp_actions = [
            action("meta.describe", data=payload, metadata=lp_metadata),
            action("data.sample", data=payload, metadata=lp_metadata),
        ]
    envelope = Envelope(
        command="meta.latest-partition",
        status="success",
        data=payload,
        metadata=lp_metadata,
        agent_hints=AgentHints(actions=lp_actions, warnings=warnings),
    )
    self.log("meta.latest-partition", envelope.status, envelope.metadata)
    return envelope


def meta_freshness(
    self,
    table_name: 'str',
    project: 'str | None' = None,
    *,
    schema: 'str | None' = None,
) -> 'Envelope':
    (
        target_project,
        effective_schema,
        _cache_schema,
        target_table,
        qualified_name,
    ) = self._resolve_table_scope(table_name, project=project, schema=schema)
    payload, warnings = self.backend.freshness_info(
        target_table, project=target_project, schema=effective_schema,
    )
    payload = dict(payload)
    payload.update(
        {
            "table_name": target_table,
            "schema_name": effective_schema,
            "qualified_name": qualified_name,
        }
    )
    fresh_metadata = {"project": target_project, "schema": effective_schema}
    fresh_actions = []
    if payload.get("freshness_status") == "stale":
        fresh_actions.append(action("job.submit", data=payload, metadata=fresh_metadata))
    fresh_actions.extend([
        action("meta.latest-partition", data=payload, metadata=fresh_metadata),
        action("data.sample", data=payload, metadata=fresh_metadata),
        action("query", data=payload, metadata=fresh_metadata),
    ])
    envelope = Envelope(
        command="meta.freshness",
        status="success",
        data=payload,
        metadata=fresh_metadata,
        agent_hints=AgentHints(actions=fresh_actions, warnings=warnings),
    )
    self.log("meta.freshness", envelope.status, envelope.metadata)
    return envelope


def meta_freshness_batch(self, request):
    targets, sections = metadata_request(request, sections=("freshness", "latest_partition"), table_only=True)
    items = []
    for target in targets:
        entry = {"target": target, "sections": {}, "errors": {}}
        for section in sections:
            read = self.meta_freshness if section == "freshness" else self.meta_latest_partition
            try:
                entry["sections"][section] = read(
                    target["name"], project=target["project"], schema=target["schema"],
                ).data
            except MaxCError as exc:
                entry["errors"][section] = exc.to_payload().to_dict()
        items.append(entry)
    return self._metadata_batch_envelope("meta.freshness", items)


def meta_partitions(
    self,
    table_name: 'str',
    project: 'str | None' = None,
    *,
    limit: 'int' = 100,
    schema: 'str | None' = None,
    partition_filter: 'str | None' = None,
    cursor: 'str | None' = None,
) -> 'Envelope':
    (
        target_project,
        effective_schema,
        _cache_schema,
        target_table,
        qualified_name,
    ) = self._resolve_table_scope(table_name, project=project, schema=schema)
    if partition_filter is not None:
        import re
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*='[A-Za-z0-9_.:/+-]+'", partition_filter):
            raise ValidationError("--partition-filter accepts one equality such as ds='20261126'.")
    scope = ["meta.partitions", target_project, effective_schema, target_table, partition_filter]
    offset = collection_offset(cursor, scope)
    page = {}
    if offset:
        page["offset"] = offset
    if partition_filter is not None:
        page["partition_filter"] = partition_filter
    payload, warnings = self.backend.list_partitions(
        target_table,
        limit=limit,
        project=target_project,
        schema=effective_schema,
        **page,
    )
    payload = dict(payload)
    payload["next_cursor"] = collection_cursor(offset + limit, scope) if payload.get("has_more") else None
    payload.update(
        {
            "table_name": target_table,
            "schema_name": effective_schema,
            "qualified_name": qualified_name,
        }
    )
    mp_metadata = {"project": target_project, "schema": effective_schema}
    envelope = Envelope(
        command="meta.partitions",
        status="success",
        data=payload,
        metadata=mp_metadata,
        agent_hints=AgentHints(
            actions=[
                action("query", data=payload, metadata=mp_metadata),
                action("meta.latest-partition", data=payload, metadata=mp_metadata),
            ],
            warnings=warnings,
        ),
    )
    self.log("meta.partitions", envelope.status, envelope.metadata)
    return envelope


def meta_list_projects(self, *, prefix=None, limit=None, cursor=None) -> 'Envelope':
    """List all projects owned by the current user."""
    projects = self.backend.list_projects()
    lp_data = self._metadata_collection("projects", projects, ["projects", prefix], prefix, limit, cursor)
    lp_metadata = {"backend": "odps"}
    envelope = Envelope(
        command="meta.list-projects",
        status="success",
        data=lp_data,
        metadata=lp_metadata,
        agent_hints=AgentHints(
            actions=[
                action("session.set", data=lp_data, metadata=lp_metadata),
                action("meta.list-schemas", data=lp_data, metadata=lp_metadata),
            ],
        ),
    )
    self.log("meta.list-projects", envelope.status, envelope.metadata)
    return envelope


def meta_list_schemas(self, *, project: 'str | None' = None, prefix=None, limit=None, cursor=None) -> 'Envelope':
    """Report a project's namespace model and list any visible schemas."""
    target_project = project or self.config.default_project
    try:
        schemas = self.backend.list_schemas(project=target_project)
    except TwoTierNamespaceError:
        schemas = []
        namespace_model = "2-tier"
    else:
        namespace_model = "3-tier"
    ls_data = self._metadata_collection("schemas", schemas, ["schemas", target_project, prefix], prefix, limit, cursor)
    ls_data["namespace_model"] = namespace_model
    ls_metadata = {"project": target_project}
    envelope = Envelope(
        command="meta.list-schemas",
        status="success",
        data=ls_data,
        metadata=ls_metadata,
        agent_hints=AgentHints(
            actions=[
                action("meta.list-tables", data=ls_data, metadata=ls_metadata),
                action("meta.search", data=ls_data, metadata=ls_metadata),
            ],
            warnings=[] if schemas or namespace_model == "2-tier" else [
                "The project supports 3-tier namespaces, but no schemas were returned. "
                "Verify schema visibility before choosing a table-name shape."
            ],
        ),
    )
    self.log("meta.list-schemas", envelope.status, envelope.metadata)
    return envelope


def _metadata_collection(key, rows, scope, prefix, limit, cursor):
    if prefix is None and limit is None and cursor is None:
        return {key: rows, "total": len(rows)}
    if prefix is not None:
        rows = [row for row in rows if (row.get("name") or row.get("project_name") or "").startswith(prefix)]
    start = collection_offset(cursor, scope)
    stop = start + (50 if limit is None else limit)
    return {
        key: rows[start:stop], "total": len(rows), "has_more": stop < len(rows),
        "next_cursor": collection_cursor(stop, scope) if stop < len(rows) else None,
    }


def _table_payload(self, table: 'TableDefinition', full: 'bool' = False) -> 'dict[str, Any]':
    # Calculate size in MB
    size_mb = (table.size_bytes / (1024 * 1024)) if table.size_bytes else 0

    payload = {
        "table_name": table.name,
        "description": table.description,
        "row_count": None,  # Not available from TableDefinition
        "size_mb": round(size_mb, 2),
        "column_count": len(table.columns),
        "table_type": table.table_type,
        "owner": table.owner,
        "created_at": table.created_at,
        "updated_at": table.updated_at,
    }
    if table.last_metadata_modified_at is not None:
        payload["last_metadata_modified_at"] = table.last_metadata_modified_at

    if full:
        # Full mode: return all columns
        columns_payload = [
            {"name": column.name, "type": column.type, "comment": column.comment}
            for column in table.columns
        ]
        payload["schema"] = columns_payload
        payload["columns"] = columns_payload
        payload["has_more_columns"] = False
        # Full mode: include complete sample rows
        payload["sample_preview"] = table.sample_rows[:2]
    else:
        # Summary mode: return first 10 columns only
        display_columns = table.columns[:10]
        columns_payload = [
            {"name": column.name, "type": column.type, "comment": column.comment}
            for column in display_columns
        ]
        payload["schema"] = columns_payload
        payload["columns"] = columns_payload
        payload["has_more_columns"] = len(table.columns) > 10
        payload["remaining_columns"] = max(0, len(table.columns) - 10)

        # Summary mode: no sample preview (keep it lightweight)
        payload["sample_preview"] = []

    # TableDefinition does not carry authoritative primary-key metadata.
    payload["primary_key"] = None
    payload["primary_key_status"] = "unverified"

    # Add partition columns
    payload["partition_columns"] = [
        {"name": column.name, "type": column.type, "comment": column.comment}
        for column in table.partition_columns
    ]

    # Add other metadata
    payload["partitions"] = table.partitions
    payload["lineage"] = {
        "upstream_tables": table.upstream_tables,
        "downstream_tables": table.downstream_tables,
    }
    payload["extra_metadata"] = table.extra_metadata

    return payload
