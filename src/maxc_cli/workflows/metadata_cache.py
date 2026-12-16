"""Metadata cache operations."""

from time import monotonic
from typing import Any, Callable

from ..exceptions import (
    ErrorPayload,
    TwoTierNamespaceError,
    ValidationError,
)
from ..models import (
    AgentHints,
    Envelope,
    action,
)
from ..state.cache import CacheSnapshotBusyError


def cache_build(
    self,
    *,
    project: 'str | None' = None,
    max_workers: 'int' = 8,
    schema_name: 'str | None' = None,
    async_mode: 'bool' = False,
    progress_callback: 'Callable[[dict[str, Any]], None] | None' = None,
) -> 'Envelope':
    """Build metadata cache for a verified namespace.

    Args:
        project: Project name
        max_workers: Number of concurrent workers
        schema_name: Specific schema to build. Required for 3-tier projects.
        async_mode: Deprecated compatibility flag. Builds complete synchronously.
        progress_callback: Optional callback for build progress events
    """
    import uuid

    target_project = project or self.config.default_project
    effective_schema = schema_name or self.config.default_schema
    namespace_model = "3-tier" if effective_schema else "unknown"
    if effective_schema is None:
        try:
            self.backend.list_schemas(project=target_project)
        except TwoTierNamespaceError:
            namespace_model = "2-tier"
        except Exception as exc:
            raise ValidationError(
                "Could not verify whether the project uses a 2-tier or "
                "3-tier namespace.",
                suggestion=(
                    f"Run `maxc catalog schema list --project {target_project} "
                    "--json`, then pass --schema for a 3-tier project."
                ),
            ) from exc
        else:
            raise ValidationError(
                f"Project `{target_project}` uses 3-tier namespaces; cache "
                "build requires an explicit schema.",
                suggestion=(
                    f"Run `maxc catalog schema list --project {target_project} "
                    "--json`, then rerun `maxc catalog cache build --schema <name>`."
                ),
            )
    if progress_callback is not None:
        progress_callback(
            {
                "type": "listing_start",
                "project": target_project,
                "schema_name": effective_schema,
            }
        )

    all_tables, _ = self.backend.list_tables(
        schema=effective_schema,
        project=target_project,
    )
    tables = all_tables

    if progress_callback is not None:
        progress_callback(
            {
                "type": "listing_complete",
                "project": target_project,
                "schema_name": effective_schema,
                "total_tables": len(tables),
            }
        )

    build_id = str(uuid.uuid4())[:8]

    envelope = self._build_cache_sync(
        target_project,
        build_id,
        tables,
        max_workers,
        effective_schema,
        namespace_model=namespace_model,
        progress_callback=progress_callback,
    )
    if async_mode:
        # A non-daemon thread does not make a short-lived CLI command
        # asynchronous: Python waits for it during interpreter shutdown.
        # Keep accepting the historical flag, but report the behavior
        # truthfully until a supervised detached-worker design exists.
        envelope.data["async_requested"] = True
        envelope.agent_hints = envelope.agent_hints or AgentHints()
        envelope.agent_hints.warnings.insert(
            0,
            "`--async` is deprecated and no detached worker is available; "
            "this cache build completed synchronously.",
        )
    return envelope


def _build_cache_sync(
    self,
    project: 'str',
    build_id: 'str',
    tables: 'list',
    max_workers: 'int',
    schema_name: 'str | None' = None,
    namespace_model: 'str | None' = None,
    initialize_status: 'bool' = True,
    progress_callback: 'Callable[[dict[str, Any]], None] | None' = None,
) -> 'Envelope':
    """Synchronous cache build with progress tracking."""
    import threading
    from concurrent.futures import ThreadPoolExecutor, as_completed

    started = monotonic()
    cached_count = 0
    created_count = 0
    updated_count = 0
    errors: list[str] = []
    lock = threading.Lock()

    if initialize_status:
        self.cache.start_build(project, build_id, len(tables))
    if progress_callback is not None:
        progress_callback(
            {
                "type": "build_start",
                "project": project,
                "schema_name": schema_name,
                "build_id": build_id,
                "total_tables": len(tables),
            }
        )

    resolved_namespace_model = namespace_model or (
        "3-tier" if schema_name else "2-tier"
    )
    write_schema = schema_name or "default"

    def fetch_and_cache(
        table_name: 'str',
    ) -> 'tuple[str, str | None]':
        try:
            describe_metadata = getattr(
                self.backend,
                "describe_table_metadata",
                self.backend.describe_table,
            )
            full_table = describe_metadata(
                table_name, project=project, schema=schema_name,
            )
            existing = self.cache.get_cached_table(project, full_table.name, write_schema)
            columns = [
                {"name": c.name, "type": c.type, "comment": c.comment}
                for c in full_table.columns
            ]
            self.cache.cache_table(
                project=project,
                table_name=full_table.name,
                description=full_table.description,
                columns=columns,
                partitions=[column.name for column in full_table.partition_columns],
                schema_name=write_schema,
            )
            return ("updated" if existing else "created"), None
        except Exception as exc:
            return "error", f"{table_name}: {exc}"

    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = {executor.submit(fetch_and_cache, t.name): t.name for t in tables}
        for future in as_completed(futures):
            outcome, error = future.result()
            with lock:
                if error:
                    errors.append(error)
                else:
                    cached_count += 1
                    if outcome == "updated":
                        updated_count += 1
                    else:
                        created_count += 1
                processed_count = cached_count + len(errors)
                self.cache.update_build_progress(
                    project, build_id, processed_count, len(errors)
                )
                if progress_callback is not None:
                    progress_callback(
                        {
                            "type": "progress",
                            "project": project,
                            "schema_name": schema_name,
                            "build_id": build_id,
                            "cached_tables": cached_count,
                            "processed_tables": processed_count,
                            "failed_tables": len(errors),
                            "total_tables": len(tables),
                        }
                    )

    all_failed = bool(tables) and cached_count == 0 and bool(errors)
    if all_failed:
        build_status = "failed"
        self.cache.complete_build(
            project,
            build_id,
            error_message=f"{len(errors)} errors",
            status=build_status,
        )
    elif errors:
        build_status = "completed_with_errors"
        self.cache.complete_build(
            project,
            build_id,
            error_message=f"{len(errors)} errors",
            status=build_status,
        )
    else:
        build_status = "completed" if tables else "empty"
        self.cache.complete_build(project, build_id)

    stats = self.cache.get_cache_stats(project, write_schema)
    elapsed_ms = int((monotonic() - started) * 1000)
    build_metadata = {
        "project": project,
        "schema": schema_name,
        "build_id": build_id,
        "namespace_model": resolved_namespace_model,
    }
    build_data = {
        "action": "build",
        "build_id": build_id,
        "mode": "sync",
        "build_status": build_status,
        "scope": "project" if resolved_namespace_model == "2-tier" else "schema",
        "schema_name": schema_name,
        "namespace_model": resolved_namespace_model,
        "tables_scanned": len(tables),
        "cache_entries_created": created_count,
        "cache_entries_updated": updated_count,
        "cached_tables": cached_count,
        "processed_tables": cached_count + len(errors),
        "total_tables": len(tables),
        "tables_failed": len(errors),
        "elapsed_ms": elapsed_ms,
        "cache_location": str(self.cache.db_path),
        "errors": errors[:10] if errors else [],
        "stats": stats,
    }
    if all_failed:
        build_actions = [action("meta.cache.build", data=build_data, metadata=build_metadata)]
        build_warnings = ["No table metadata was cached."]
        build_error = ErrorPayload(
            code="CACHE_BUILD_FAILED",
            message=f"Failed to cache all {len(tables)} table(s).",
            suggestion=(
                "Inspect data.errors, verify project/schema access, and retry `maxc catalog cache build`."
            ),
            recoverable=True,
            context={"errors": errors[:10]},
        )
    elif not tables:
        build_actions = [
            action("meta.list-tables", data=build_data, metadata=build_metadata),
            action("meta.cache.build", data=build_data, metadata=build_metadata),
        ]
        build_warnings = [
            "No tables were found. Verify the project and schema before treating the cache as ready."
        ]
        build_error = None
    else:
        build_actions = [
            action("meta.search", data={}, metadata=build_metadata),
            action("meta.search-columns", data={}, metadata=build_metadata),
        ]
        build_warnings = (
            [f"Failed to cache {len(errors)} table(s)."] if errors else []
        )
        build_error = None

    envelope = Envelope(
        command="meta.cache.build",
        status="failure" if all_failed else "success",
        data=build_data,
        metadata=build_metadata,
        error=build_error,
        agent_hints=AgentHints(
            actions=build_actions,
            warnings=build_warnings,
        ),
    )
    if progress_callback is not None:
        progress_callback(
            {
                "type": "completed",
                "project": project,
                "schema_name": schema_name,
                "build_id": build_id,
                "cached_tables": cached_count,
                "processed_tables": cached_count + len(errors),
                "failed_tables": len(errors),
                "total_tables": len(tables),
                "status": envelope.status,
                "build_status": envelope.data["build_status"],
            }
        )
    self.log("meta.cache.build", envelope.status, envelope.metadata)
    return envelope


def cache_build_status(
    self, *, project: 'str | None' = None, build_id: 'str | None' = None
) -> 'Envelope':
    """Get cache build status."""
    target_project = project or self.config.default_project
    try:
        status = self._read_only_cache().get_build_status(target_project, build_id)
    except CacheSnapshotBusyError as exc:
        metadata = {"project": target_project}
        if build_id:
            metadata["build_id"] = build_id
        return Envelope(
            command="meta.cache.status",
            status="failure",
            data=None,
            metadata=metadata,
            error=exc.to_payload(),
        )

    if status:
        status = {"found": True, **status}
        bs_metadata = {"project": target_project, "build_id": status["build_id"]}
        if status["status"] in ["failed", "completed", "completed_with_errors"]:
            bs_actions = [action("meta.cache.build", data=status, metadata=bs_metadata)]
        else:
            bs_actions = [action("meta.cache.status", data=status, metadata=bs_metadata)]
        envelope = Envelope(
            command="meta.cache.status",
            status="success",
            data=status,
            metadata=bs_metadata,
            agent_hints=AgentHints(
                actions=bs_actions,
                insights=[
                    f"Build progress: {status['progress_percent']}% ({status['processed_tables']}/{status['total_tables']})"
                ]
                if status["status"] == "running"
                else [],
            ),
        )
    else:
        bs_metadata = {"project": target_project}
        if build_id:
            bs_metadata["build_id"] = build_id
        envelope = Envelope(
            command="meta.cache.status",
            status="success",
            data={
                "found": False,
                "project": target_project,
                "build_id": build_id,
                "status": "not_found",
                "message": "No cache build record was found.",
            },
            metadata=bs_metadata,
            agent_hints=AgentHints(
                actions=[action("meta.cache.build", data={}, metadata=bs_metadata)],
            ),
        )
    return envelope


def cache_status(self, *, project: 'str | None' = None, schema_name: 'str | None' = None) -> 'Envelope':
    """Get cache status."""
    target_project = project or self.config.default_project
    cache = self._read_only_cache()
    try:
        stats = cache.get_cache_stats(target_project, schema_name)
        schemas = cache.get_schemas(target_project)
        semantic_count = cache.get_semantic_count(target_project, schema_name)
        fts_count = cache.get_fts_count(target_project, schema_name)
    except CacheSnapshotBusyError as exc:
        return Envelope(
            command="meta.cache.status",
            status="failure",
            data=None,
            metadata={"project": target_project, "schema": schema_name},
            error=exc.to_payload(),
        )

    cs_data = {
            **stats,
            "schemas": schemas,
            "schema_name": schema_name,
            "semantic_count": semantic_count,
            "fts_available": cache.fts_available,
            "fts_entries": fts_count,
        }
    cs_metadata = {"project": target_project, "schema": schema_name}
    if stats["table_count"] == 0:
        cs_actions = [action("meta.cache.build", data=cs_data, metadata=cs_metadata)]
    else:
        cs_actions = [action("meta.search", data=cs_data, metadata=cs_metadata)]
    envelope = Envelope(
        command="meta.cache.status",
        status="success",
        data=cs_data,
        metadata=cs_metadata,
        agent_hints=AgentHints(
            actions=cs_actions,
        ),
    )
    return envelope


def cache_clear(
    self,
    *,
    project: 'str | None' = None,
    schema_name: 'str | None' = None,
    force: 'bool' = False,
    dry_run: 'bool' = False,
) -> 'Envelope':
    """Clear metadata cache.

    Default behavior is dry-run: count the cached entries that would be
    cleared, return them as ``would_delete`` and a warning, and do not
    touch the cache. Pass ``force=True`` to actually delete. Passing
    ``dry_run=True`` is equivalent to the default but makes intent
    explicit (and remains a dry-run even if the user also passes
    ``force=True``).
    """
    target_project = project or self.config.default_project
    # Counting a dry-run must be observational: do not create/migrate the
    # SQLite database merely to report that an empty cache would delete
    # zero rows. The same stable snapshot also supplies the pre-delete
    # counts for an explicit --force operation.
    read_cache = self._read_only_cache()
    cache_stats = read_cache.get_cache_stats(target_project, schema_name)
    table_count = int(cache_stats.get("table_count", 0))
    semantic_count = read_cache.get_semantic_count(target_project, schema_name)
    fts_count = read_cache.get_fts_count(target_project, schema_name)
    cc_metadata = {"project": target_project, "schema": schema_name}
    scope = f"project `{target_project}`"
    if schema_name:
        scope += f", schema `{schema_name}`"
    semantic_note = ""
    if semantic_count:
        semantic_note = (
            f" {semantic_count} semantic annotation(s) are preserved; "
            "clear them explicitly with `semantic annotation clear`."
        )

    if dry_run or not force:
        if dry_run:
            warning = (
                f"Dry run: {table_count} cached table entries in {scope} would be cleared. "
                f"No changes were made.{semantic_note}"
            )
        else:
            warning = (
                f"{table_count} cached table entries in {scope} would be cleared. "
                "Re-run with `--force` to apply, or `--dry-run` to acknowledge explicitly."
                f"{semantic_note}"
            )
        cc_data = {
            "deleted_tables": 0,
            "would_delete": table_count,
            "would_delete_tables": table_count,
            "would_delete_fts_entries": fts_count,
            "preserved_semantics": semantic_count,
            "schema_name": schema_name,
            "dry_run": True,
        }
        actions = []
        if not dry_run and table_count > 0:
            actions.append(
                action(
                    "meta.cache.clear",
                    data=cc_data,
                    metadata=cc_metadata,
                    effect="local_write",
                    confirmation_required=True,
                    agent_allowed=False,
                )
            )
        envelope = Envelope(
            command="meta.cache.clear",
            status="success",
            data=cc_data,
            metadata=cc_metadata,
            agent_hints=AgentHints(
                actions=actions,
                warnings=[warning],
            ),
        )
        return envelope

    if table_count or (fts_count or 0):
        deleted = self.cache.clear_table_cache(target_project, schema_name)
    else:
        deleted = 0
    cc_data = {
        "deleted_tables": deleted,
        "deleted_fts_entries": fts_count,
        "preserved_semantics": semantic_count,
        "schema_name": schema_name,
        "dry_run": False,
    }
    envelope = Envelope(
        command="meta.cache.clear",
        status="success",
        data=cc_data,
        metadata=cc_metadata,
        agent_hints=AgentHints(
            actions=[action("meta.cache.build", data=cc_data, metadata=cc_metadata)],
            warnings=[semantic_note.strip()] if semantic_note else [],
        ),
    )
    return envelope
