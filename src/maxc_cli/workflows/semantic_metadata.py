"""Semantic metadata operations."""

from typing import Any

from ..exceptions import (
    ErrorPayload,
    ValidationError,
)
from ..models import (
    AgentHints,
    Envelope,
    action,
)
from ..state.cache import CacheSnapshotBusyError


def _resolve_semantic_table_scope(
    self,
    table_name: 'str',
    *,
    project: 'str | None' = None,
    schema: 'str | None' = None,
) -> 'tuple[str, str, str]':
    """Resolve one local semantic record without guessing a project/schema.

    A two-part name is interpreted as ``schema.table``. Cross-project access
    should use ``--project`` or an unambiguous ``project.schema.table`` name.
    """
    value = table_name.strip()
    parts = value.split(".") if value else []
    if not parts or any(not part.strip() for part in parts) or len(parts) > 3:
        raise ValidationError(
            "Semantic metadata requires a table, schema.table, or project.schema.table name."
        )

    parsed_project: str | None = None
    parsed_schema: str | None = None
    if len(parts) == 3:
        parsed_project, parsed_schema, value = parts
    elif len(parts) == 2:
        parsed_schema, value = parts
    else:
        value = parts[0]

    if project and parsed_project and project != parsed_project:
        raise ValidationError(
            "The table project conflicts with --project.",
            suggestion="Use one verified project identity for the semantic operation.",
        )
    if schema and parsed_schema and schema != parsed_schema:
        raise ValidationError(
            "The table schema conflicts with --schema.",
            suggestion="Use one verified schema identity for the semantic operation.",
        )

    target_project = (parsed_project or project or self.config.default_project or "").strip()
    target_schema = (parsed_schema or schema or self.config.default_schema or "default").strip()
    if not target_project:
        raise ValidationError(
            "Semantic metadata requires an active project.",
            suggestion="Pass --project or set an explicit project with `session set --project <project>`.",
        )
    if not target_schema:
        raise ValidationError("Semantic metadata requires a non-empty schema.")
    return target_project, target_schema, value.strip()


def _resolve_semantic_collection_scope(
    self,
    *,
    project: 'str | None' = None,
    schema: 'str | None' = None,
) -> 'tuple[str, str | None]':
    target_project = (project or self.config.default_project or "").strip()
    target_schema = schema.strip() if schema is not None else None
    if not target_project:
        raise ValidationError(
            "Semantic metadata requires an active project.",
            suggestion="Pass --project or set an explicit project with `session set --project <project>`.",
        )
    if schema is not None and not target_schema:
        raise ValidationError("--schema must not be empty.")
    return target_project, target_schema


def semantic_manage(self, operation: str, *, namespace: 'str | None' = None, **options) -> 'Envelope':
    """Run a remote SemanticSpec workflow, separate from local annotations."""
    from .semantic_management import SemanticManager

    manager = SemanticManager(self.backend, namespace)
    data = manager.execute(operation, **options)
    command = "semantic." + operation
    metadata = {"namespace": manager.namespace}
    status = "pending" if operation == "suggestions.generate" else "success"
    envelope = Envelope(command=command, status=status, data=data,
                        metadata=metadata,
                        agent_hints=AgentHints(actions=manager.actions, warnings=manager.warnings))
    self.log(command, envelope.status, metadata)
    return envelope


def semantic_set(
    self,
    table_name: 'str',
    semantic_desc: 'str | None' = None,
    use_cases: 'list[str] | None' = None,
    sample_questions: 'list[str] | None' = None,
    column_semantics: 'list[dict[str, Any]] | None' = None,
    relations: 'list[dict[str, Any]] | None' = None,
    stats: 'dict[str, Any] | None' = None,
    *,
    project: 'str | None' = None,
    schema: 'str | None' = None,
) -> 'Envelope':
    """Set semantic metadata for a table (data provided by Agent)."""
    if not any(
        (
            semantic_desc,
            use_cases,
            sample_questions,
            column_semantics,
            relations,
            stats,
        )
    ):
        raise ValidationError(
            "Semantic metadata is required; an empty semantic set would erase useful context.",
            suggestion=(
                "Provide at least one of --desc, --use-cases, --sample-questions, "
                "--column-semantics, --relations, or --stats. Use `semantic annotation "
                "clear` when removal is intentional."
            ),
        )
    target_project, target_schema, target_table = self._resolve_semantic_table_scope(
        table_name,
        project=project,
        schema=schema,
    )
    try:
        self.cache.save_semantic(
            project=target_project,
            table_name=target_table,
            semantic_desc=semantic_desc or "",
            use_cases=use_cases or [],
            sample_questions=sample_questions or [],
            column_semantics=column_semantics or [],
            schema_name=target_schema,
            relations=relations,
            stats=stats,
        )

        envelope = Envelope(
            command="meta.semantic.set",
            status="success",
            data={
                "action": "set_semantic",
                "table_name": target_table,
                "qualified_name": f"{target_schema}.{target_table}",
                "has_description": bool(semantic_desc),
                "use_cases_count": len(use_cases) if use_cases else 0,
                "sample_questions_count": len(sample_questions) if sample_questions else 0,
                "column_semantics_count": len(column_semantics) if column_semantics else 0,
            },
            metadata={
                "project": target_project,
                "schema": target_schema,
            },
            agent_hints=AgentHints(
                actions=[
                    action(
                        "meta.describe",
                        data={"table_name": target_table},
                        metadata={"project": target_project, "schema": target_schema},
                    ),
                ],
                insights=["Semantic metadata has been saved to local cache."],
            ),
        )
    except Exception as exc:
        envelope = Envelope(
            command="meta.semantic.set",
            status="failure",
            data=None,
            metadata={
                "project": target_project,
                "schema": target_schema,
            },
            error=ErrorPayload(
                code="SEMANTIC_SET_ERROR",
                message=str(exc),
                recoverable=False,
                suggestion="Check the error message and try again.",
            ),
            agent_hints=None,
        )

    self.log("meta.semantic.set", envelope.status, envelope.metadata)
    return envelope


def semantic_get(
    self,
    table_name: 'str',
    project: 'str | None' = None,
    schema: 'str | None' = None,
) -> 'Envelope':
    """Get semantic metadata for a table."""
    target_project, target_schema, target_table = self._resolve_semantic_table_scope(
        table_name,
        project=project,
        schema=schema,
    )
    try:
        semantic = self._read_only_cache().get_semantic(
            project=target_project,
            table_name=target_table,
            schema_name=target_schema,
        )

        if semantic:
            envelope = Envelope(
                command="meta.semantic.get",
                status="success",
                data={
                    "table_name": target_table,
                    "qualified_name": f"{target_schema}.{target_table}",
                    "semantic": semantic,
                },
                metadata={
                    "project": target_project,
                    "schema": target_schema,
                },
                agent_hints=AgentHints(
                    actions=[
                        action("meta.describe", data={"table_name": target_table}, metadata={"project": target_project, "schema": target_schema}),
                    ],
                ),
            )
        else:
            envelope = Envelope(
                command="meta.semantic.get",
                status="success",
                data={
                    "table_name": target_table,
                    "qualified_name": f"{target_schema}.{target_table}",
                    "semantic": None,
                },
                metadata={
                    "project": target_project,
                    "schema": target_schema,
                },
                agent_hints=AgentHints(
                    warnings=["No semantic metadata found. Use `maxc semantic annotation set` to add metadata."],
                    actions=[
                        action(
                            "meta.semantic.set",
                            data={"table_name": target_table},
                            metadata={"project": target_project, "schema": target_schema},
                            confirmation_required=True,
                            agent_allowed=False,
                        ),
                    ],
                ),
            )
    except CacheSnapshotBusyError as exc:
        envelope = Envelope(
            command="meta.semantic.get",
            status="failure",
            data=None,
            metadata={
                "project": target_project,
                "schema": target_schema,
            },
            error=exc.to_payload(),
            agent_hints=None,
        )
    except Exception as exc:
        envelope = Envelope(
            command="meta.semantic.get",
            status="failure",
            data=None,
            metadata={
                "project": target_project,
                "schema": target_schema,
            },
            error=ErrorPayload(
                code="SEMANTIC_GET_ERROR",
                message=str(exc),
                recoverable=False,
                suggestion="Check the error message and try again.",
            ),
            agent_hints=None,
        )

    return envelope


def semantic_clear(
    self,
    *,
    table_name: 'str | None' = None,
    schema_name: 'str | None' = None,
    project: 'str | None' = None,
    all_semantics: 'bool' = False,
) -> 'Envelope':
    """Remove local semantic annotations from an explicit project scope."""
    if bool(table_name) == bool(all_semantics):
        raise ValidationError("Provide exactly one table name or all_semantics=True.")
    target_table: str | None
    if table_name:
        target_project, effective_schema, target_table = self._resolve_semantic_table_scope(
            table_name,
            project=project,
            schema=schema_name,
        )
    else:
        target_project, effective_schema = self._resolve_semantic_collection_scope(
            project=project,
            schema=schema_name,
        )
        target_table = None
    cleared = self.cache.clear_semantic(
        project=target_project,
        table_name=target_table,
        schema_name=effective_schema,
    )
    scope = "project" if all_semantics and effective_schema is None else (
        "schema" if all_semantics else "table"
    )
    data = {
        "cleared": cleared,
        "scope": scope,
        "project": target_project,
        "schema": effective_schema,
        "table_name": target_table,
    }
    warnings = [] if cleared else [
        "No semantic metadata matched the requested project/schema/table scope."
    ]
    envelope = Envelope(
        command="meta.semantic.clear",
        status="success",
        data=data,
        metadata={"project": target_project, "schema": effective_schema},
        agent_hints=AgentHints(
            actions=[
                action(
                    "meta.semantic.list-missing",
                    metadata={"project": target_project, "schema": effective_schema},
                )
            ],
            warnings=warnings,
        ),
    )
    self.log(
        "meta.semantic.clear",
        envelope.status,
        {
            "project": target_project,
            "schema": effective_schema,
            "table_name": target_table,
            "cleared": cleared,
        },
    )
    return envelope


def semantic_list_missing(
    self,
    *,
    project: 'str | None' = None,
    schema: 'str | None' = None,
) -> 'Envelope':
    """List tables without semantic metadata."""
    target_project, target_schema = self._resolve_semantic_collection_scope(
        project=project,
        schema=schema,
    )
    try:
        cache = self._read_only_cache()
        # Get all cached tables
        all_tables = cache.get_all_cached_tables(
            project=target_project,
            schema_name=target_schema,
        )

        # Get tables with semantic metadata
        semantic_tables = cache.get_all_semantics(
            project=target_project,
            schema_name=target_schema,
        )
        semantic_table_keys = {
            (t["schema_name"], t["table_name"]) for t in semantic_tables
        }

        # Find tables missing semantic metadata
        missing = [
            t for t in all_tables
            if (t["schema_name"], t["table_name"]) not in semantic_table_keys
        ]

        warnings: list[str] = []
        if len(all_tables) == 0:
            warnings.append(
                "Cache is empty — no tables to analyze. Run "
                "`maxc catalog cache build` first to populate metadata."
            )

        envelope = Envelope(
            command="meta.semantic.list-missing",
            status="success",
            data={
                "total_cached_tables": len(all_tables),
                "with_semantic": len(semantic_tables),
                "missing_semantic": len(missing),
                "tables": [
                    {
                        "table_name": t["table_name"],
                        "qualified_name": f'{t["schema_name"]}.{t["table_name"]}',
                        "schema_name": t["schema_name"],
                        "description": t.get("description", ""),
                        "column_count": len(t.get("columns", [])),
                    }
                    for t in missing[:50]  # Limit to 50 tables
                ],
            },
            metadata={
                "project": target_project,
                "schema": target_schema,
            },
            agent_hints=AgentHints(
                insights=[f"{len(missing)} tables lack semantic metadata."],
                warnings=warnings,
                actions=[
                    action(
                        "meta.semantic.set",
                        data={"table_name": missing[0]["table_name"]},
                        metadata={
                            "project": target_project,
                            "schema": missing[0]["schema_name"],
                        },
                        confirmation_required=True,
                        agent_allowed=False,
                    )
                ] if missing else [],
            ),
        )
    except CacheSnapshotBusyError as exc:
        envelope = Envelope(
            command="meta.semantic.list-missing",
            status="failure",
            data=None,
            metadata={
                "project": target_project,
                "schema": target_schema,
            },
            error=exc.to_payload(),
            agent_hints=None,
        )
    except Exception as exc:
        envelope = Envelope(
            command="meta.semantic.list-missing",
            status="failure",
            data=None,
            metadata={
                "project": target_project,
                "schema": target_schema,
            },
            error=ErrorPayload(
                code="SEMANTIC_LIST_MISSING_ERROR",
                message=str(exc),
                recoverable=False,
                suggestion="Check the error message and try again.",
            ),
            agent_hints=None,
        )

    return envelope
