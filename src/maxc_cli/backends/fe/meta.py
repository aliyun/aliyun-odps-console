"""Meta-related mixin for OdpsBackend."""

import hashlib
from io import BytesIO
from itertools import islice
from typing import Any

from odps.errors import ODPSError
from odps.types import PartitionSpec

from ...config import TableColumn, TableDefinition
from ...contracts.partitions import (
    build_freshness_info,
    build_latest_partition_info,
    partition_spec_text,
)
from ...contracts.values import _dt_to_iso, record_to_dict
from ...exceptions import ValidationError
from .errors import translate_odps_error
from .namespace import namespace_model, remember_namespace, two_tier_error


class MetaMixin:
    """Mixin providing metadata methods."""

    def inspect_udf(self, *, project, schema, name, class_name, resource, sha256, size):
        """Compare fresh resource bytes and the complete registration in one explicit scope.

        Args:
            project: Active MaxCompute project.
            schema: Active schema in that project.
            name: Bare function alias.
            class_name: Expected implementation class.
            resource: Exact resource filename.
            sha256: Expected lower-case SHA-256 of the resource bytes.
            size: Expected byte count.

        Returns:
            One of absent, uploaded, registered or conflict.
        """
        scope = {"project": project, "schema": schema}
        registered = self.client.exist_function(name, **scope)
        if not self.client.exist_resource(resource, **scope):
            return "conflict" if registered else "absent"
        item = self.client.get_resource(resource, **scope)
        item.reload()
        if item.type.value.lower() != resource.rsplit(".", 1)[1] or item.size != size:
            return "conflict"
        with item.open("rb") as reader:
            if hashlib.sha256(reader.read(size + 1)).hexdigest() != sha256:
                return "conflict"
        if not registered:
            return "uploaded"
        function = self.client.get_function(name, **scope)
        function.reload()
        # Match the raw registration like describe_function. The SDK's .resources
        # accessor caches objects and may resolve references in another project.
        references = list(object.__getattribute__(function, "_resources") or [])
        expected = {resource, f"{project}/schemas/{schema}/resources/{resource}"}
        # FE may omit /schemas/default in an otherwise fully qualified reference.
        if schema == "default":
            expected.add(f"{project}/resources/{resource}")
        if function.class_type != class_name or len(references) != 1 or references[0] not in expected:
            return "conflict"
        return "registered"

    def create_udf_resource(self, project, schema, resource, content):
        """Create a single resource without replacing an existing object.

        Args:
            project: Verified active project.
            schema: Verified active schema.
            resource: Approved Python or JAR resource name.
            content: The same bytes used for digest verification.
        """
        self.client.create_resource(resource, project=project, schema=schema,
                                    type=resource.rsplit(".", 1)[1], file_obj=BytesIO(content))

    def create_udf(self, project, schema, name, class_name, resource):
        """Register a function with one verified resource in the same scope.

        Args:
            project: Verified active project.
            schema: Verified active schema.
            name: Approved function alias.
            class_name: Approved Python or Java implementation class.
            resource: Resource whose digest was read back.
        """
        item = self.client.get_resource(resource, project=project, schema=schema)
        self.client.create_function(name, project=project, schema=schema,
                                    class_type=class_name, resources=[item])

    def list_functions(
        self,
        *,
        project: 'str | None' = None,
        schema: 'str | None' = None,
        prefix: 'str | None' = None,
        limit: int = 50,
        offset: int = 0,
    ) -> 'tuple[list[dict[str, Any]], bool]':
        """Read a bounded catalog window without per-function metadata GETs.

        Args:
            project: Function project, or the configured project.
            schema: Explicit function schema, when applicable.
            prefix: Server-side alias prefix filter.
            limit: Maximum returned functions.
            offset: Number of earlier matching catalog entries to skip.

        Returns:
            Parsed collection rows and whether another matching entry exists.
        """
        try:
            iterator = iter(self.client.list_functions(
                project=project or self.project, schema=schema, prefix=prefix,
            ))
            window = list(islice(iterator, offset, offset + limit + 1))
            # PyODPS models lazily reload missing fields. Read only parsed
            # collection fields here so List does not also require Read.
            rows = [{
                "function_name": object.__getattribute__(item, "name"),
                "class_type": object.__getattribute__(item, "class_type"),
                "owner": object.__getattribute__(item, "_owner"),
            } for item in window[:limit]]
            return rows, len(window) > limit
        except Exception as exc:
            raise translate_odps_error(exc, "list_functions") from exc

    def describe_function(
        self,
        function_name: str,
        *,
        project: 'str | None' = None,
        schema: 'str | None' = None,
    ) -> 'dict[str, Any]':
        """Read registration metadata without loading resource contents.

        Args:
            function_name: Bare registered function alias.
            project: Function project, or the configured project.
            schema: Explicit function schema, when applicable.

        Returns:
            Registration metadata with exact resource references and unknown
            signature/runtime fields. Implementation code is excluded.
        """
        try:
            function = self.client.get_function(
                function_name, project=project or self.project, schema=schema,
            )
            # get_function is lazy: reload explicitly so missing aliases fail
            # even when the SDK already knows the requested name.
            function.reload()

            def read(key: str) -> Any:
                try:
                    return object.__getattribute__(function, key)
                except AttributeError:
                    # Older supported PyODPS releases omit optional flags.
                    return None

            return {
                "function_name": read("name"),
                "class_type": read("class_type"),
                "resource_names": list(read("_resources") or []),
                "owner": read("_owner"),
                "creation_time": _dt_to_iso(read("creation_time")),
                "program_language": read("program_language"),
                "is_sql_function": self._function_boolean(read("is_sql_function")),
                "is_embedded_function": self._function_boolean(read("is_embedded_function")),
                "file_name": read("file_name"),
                "signature": None,
                "runtime_version": None,
            }
        except Exception as exc:
            raise translate_odps_error(exc, "describe_function") from exc

    @staticmethod
    def _function_boolean(value: Any) -> 'bool | None':
        if value is True or str(value).lower() == "true":
            return True
        if value is False or str(value).lower() == "false":
            return False
        return None

    def list_tables(
        self,
        *,
        schema: 'str | None' = None,
        project: 'str | None' = None,
        limit: 'int | None' = None,
        offset: 'int' = 0,
        prefix: 'str | None' = None,
        table_type: 'str | None' = None,
    ) -> 'tuple[list[TableDefinition], bool]':
        """List tables in a project, optionally filtered by schema.

        Uses ``client.list_tables()`` to iterate all tables in the project.
        Returns minimal ``TableDefinition`` stubs (name only, no schema access)
        to avoid triggering per-table ``reload()`` calls.

        When *limit* is provided, iteration is bounded via ``itertools.islice``
        so very large projects don't drag the whole table list. The returned
        ``has_more`` flag is ``True`` if at least one table beyond the window
        exists.

        Limitations:
            - Without a limit, large projects (>10k tables) may take 30+ seconds.
            - Consider running ``meta cache build`` first for faster lookups.

        Args:
            schema: Optional schema name to filter tables.
            project: Optional project override. Defaults to the configured project.
            limit: Maximum number of tables to return. ``None`` means no limit.
            offset: Number of tables to skip from the start.

        Returns:
            ``(tables, has_more)`` — ``tables`` is sorted by name within the
            requested window; ``has_more`` indicates more tables exist past
            the window.
        """
        kwargs: dict[str, Any] = {"project": project or self.project}
        if schema:
            kwargs["schema"] = schema
        if prefix is not None:
            kwargs["prefix"] = prefix
        if table_type is not None:
            kwargs["type"] = table_type
        try:
            iterator = iter(self.client.list_tables(**kwargs))
            if offset:
                # Drop *offset* items first.
                for _ in range(offset):
                    if next(iterator, None) is None:
                        return [], False
            if limit is None:
                tables = [self._table_stub(table) for table in iterator]
                has_more = False
            else:
                # Take limit + 1 to detect has_more without a second pass.
                window = list(islice(iterator, limit + 1))
                has_more = len(window) > limit
                tables = [self._table_stub(table) for table in window[:limit]]
        except Exception as exc:
            raise translate_odps_error(exc) from exc
        return sorted(tables, key=lambda item: item.name), has_more

    def describe_table(
        self,
        table_name: 'str',
        *,
        project: 'str | None' = None,
        schema: 'str | None' = None,
    ) -> 'TableDefinition':
        """Describe a table with full schema, partitions, and sample rows.

        Args:
            table_name: Table name in ``schema.table`` or bare ``table`` format.
            project: Optional project override.
            schema: Optional schema (namespace) override for 3-tier projects.

        Returns:
            Full TableDefinition with columns, partitions, and sample_rows.
        """
        table = self._get_table(table_name, project=project, schema=schema)
        partitions = self._list_partitions(table, limit=20)
        sample_rows = self._table_head(table, limit=2)
        definition = self._table_definition_from_table(table)
        definition.partitions = partitions
        definition.sample_rows = sample_rows
        return definition

    def describe_table_metadata(
        self,
        table_name: 'str',
        *,
        project: 'str | None' = None,
        schema: 'str | None' = None,
    ) -> 'TableDefinition':
        """Describe table metadata without reading rows or partition values.

        Cache builds need schema-level metadata only. Keeping this separate
        from :meth:`describe_table` avoids one sample-data request and a
        partition-list request per table while retaining columns, partition
        columns, ownership, type, timestamps, and size.

        Args:
            table_name: Table name in ``schema.table`` or bare ``table`` form.
            project: Optional project override.
            schema: Optional schema override for 3-tier projects.

        Returns:
            Table metadata with columns and partition columns, but without
            sample rows or concrete partition values.
        """
        table = self._get_table(table_name, project=project, schema=schema)
        return self._table_definition_from_table(table)

    def describe_project(self, project):
        """Read the exact project's catalog metadata.

        Args:
            project: Name of the MaxCompute project.
        """
        try:
            target = self.client.get_project(project)
            target.reload()
            return {
                "name": target.name, "owner": target.owner, "description": target.comment,
                "region": getattr(target, "region_id", None),
                "creation_time": _dt_to_iso(target.creation_time),
            }
        except Exception as exc:
            raise translate_odps_error(exc, "describe_project") from exc

    def search_tables(self, keyword: 'str', *, schema: 'str | None' = None, project: 'str | None' = None) -> 'list[dict[str, Any]]':
        """Search tables by keyword using client-side substring match.

        Iterates ``project.tables`` and filters by case-insensitive substring
        match on table name and comment. No server-side FTS is available.

        Limitations:
            - Case-insensitive substring match only.
            - Does not search column names (use ``search_columns`` for that).
            - Consider ``meta cache build`` for faster repeated searches.

        Args:
            keyword: Search term (case-insensitive substring).
            schema: Optional schema scope.

        Returns:
            List of dicts with keys: name, schema, comment, owner.
        """
        tokens = [item.lower() for item in keyword.split() if item.strip()] or [keyword.lower()]
        matches: list[dict[str, Any]] = []
        all_tables, _ = self.list_tables(schema=schema, project=project)
        for table in all_tables:
            score = 0
            searchable = f"{table.name} {table.description}".lower()
            matched_columns: list[str] = []
            for token in tokens:
                if token in searchable:
                    score += 5
            if score == 0:
                for column in table.columns:
                    text = f"{column.name} {column.comment}".lower()
                    if any(token in text for token in tokens):
                        score += 2
                        matched_columns.append(column.name)
            if score:
                qualified_name = f"{schema}.{table.name}" if schema else table.name
                matches.append(
                    {
                        "table_name": table.name,
                        "schema_name": schema,
                        "qualified_name": qualified_name,
                        "description": table.description,
                        "score": score,
                        "matched_columns": matched_columns,
                    }
                )
        return sorted(matches, key=lambda item: (-item["score"], item["table_name"]))

    def search_columns(self, keyword: 'str', *, schema: 'str | None' = None, project: 'str | None' = None) -> 'list[dict[str, Any]]':
        """Search columns across all tables by keyword.

        Iterates all tables and their columns, scoring matches by
        column name, comment, and table+column context. No server-side
        column search API is available.

        Limitations:
            - Client-side iteration only; slow without cache.
            - Scoring is heuristic (column name match > comment match).
            - Consider ``meta cache build`` for faster repeated searches.

        Args:
            keyword: Search term (case-insensitive, space-separated tokens).
            schema: Optional schema scope.

        Returns:
            Sorted list of dicts with keys: table_name, column_name, type, comment, score.
        """
        tokens = [item.lower() for item in keyword.split() if item.strip()] or [keyword.lower()]
        matches: list[dict[str, Any]] = []
        all_tables, _ = self.list_tables(schema=schema, project=project)
        for table in all_tables:
            for column in table.columns:
                score = 0
                text = f"{column.name} {column.comment}".lower()
                searchable = f"{table.name} {text}".lower()
                for token in tokens:
                    if token in column.name.lower():
                        score += 8
                    if token in text:
                        score += 4
                    if token in searchable:
                        score += 2
                if score:
                    qualified_name = f"{schema}.{table.name}" if schema else table.name
                    matches.append(
                        {
                            "table_name": table.name,
                            "schema_name": schema,
                            "qualified_name": qualified_name,
                            "column_name": column.name,
                            "type": column.type,
                            "comment": column.comment,
                            "score": score,
                        }
                    )
        return sorted(matches, key=lambda item: (-item["score"], item["table_name"], item["column_name"]))

    def list_partitions(
        self,
        table_name: 'str',
        *,
        limit: 'int' = 100,
        project: 'str | None' = None,
        schema: 'str | None' = None,
        offset: int = 0,
        partition_filter: 'str | None' = None,
    ) -> 'tuple[dict[str, Any], list[str]]':
        """List partition specs for a table along with latest-partition info.

        Args:
            table_name: Table name.
            limit: Maximum partitions to return (default 100).
            project: Optional project override.

        Returns:
            ``(payload, warnings)`` where payload includes ``table_name``,
            ``partitions`` (list of spec strings), ``visible_count``,
            ``has_more``, ``limit``, and ``latest_partition`` (the most recent
            partition spec, or ``None`` if unavailable).
        """
        table = self._get_table(table_name, project=project, schema=schema)
        definition = self._table_definition_from_table(table)
        warnings: list[str] = []

        if not definition.partition_columns:
            payload = {
                "table_name": definition.name,
                "partitions": [],
                "visible_count": 0,
                "has_more": False,
                "limit": limit,
                "latest_partition": None,
                "is_partitioned": False,
            }
            warnings.append(f"Table `{definition.name}` is not partitioned.")
            return payload, warnings

        try:
            iterator = table.iterate_partitions(spec=partition_filter) if partition_filter else table.iterate_partitions()
            window = list(islice(iterator, offset, offset + limit + 1))
        except Exception as exc:
            raise translate_odps_error(exc) from exc
        has_more = len(window) > limit
        partitions = [str(part.partition_spec) for part in window[:limit]]

        latest_partition = None if partition_filter else self._max_partition_spec(table)
        if latest_partition is None and partitions and not partition_filter and not offset and not has_more:
            latest_partition = partitions[-1]

        payload = {
            "table_name": definition.name,
            "partitions": partitions,
            "visible_count": len(partitions),
            "has_more": has_more,
            "limit": limit,
            "latest_partition": latest_partition,
            "is_partitioned": True,
        }
        if has_more:
            warnings.append(
                f"Only the first {limit} partitions are shown. "
                f"Pass --limit <N> to widen the window."
            )
        if latest_partition and partitions and latest_partition != partitions[-1]:
            warnings.append(
                f"`latest_partition` ({latest_partition}) is newer than the "
                f"last partition shown in the listing window."
            )
        return payload, warnings

    def partition_metadata(
        self,
        table_name: 'str',
        partition: 'str',
        *,
        project: 'str | None' = None,
        schema: 'str | None' = None,
    ) -> 'dict[str, Any]':
        """Read one exact partition's metadata through PyODPS.

        Args:
            table_name: Table name.
            partition: Complete partition spec.
            project: Optional project override.
            schema: Optional schema override for 3-tier projects.
        """
        try:
            spec = PartitionSpec(partition)
        except ValueError as exc:
            raise ValidationError(str(exc)) from exc
        table = self._get_table(table_name, project=project, schema=schema)
        try:
            columns = [column.name for column in table.table_schema.partitions]
            if not columns or set(spec.keys) != set(columns):
                raise ValidationError("Supply exactly the table's partition keys: " + ",".join(columns))
            spec = PartitionSpec({column: spec[column] for column in columns})
            exact = table.get_partition(spec)
            exact.reload()
        except ODPSError as exc:
            raise translate_odps_error(exc, "partition_metadata") from exc
        return {
            "partition": str(spec),
            "partition_values": dict(spec.items()),
            "source": "odps_get_partition",
            "last_meta_modified_at": _dt_to_iso(exact.last_meta_modified_time),
            "last_data_modified_at": _dt_to_iso(exact.last_data_modified_time),
        }

    def latest_partition_info(
        self,
        table_name: 'str',
        *,
        project: 'str | None' = None,
        schema: 'str | None' = None,
    ) -> 'tuple[dict[str, Any], list[str]]':
        """Get the latest partition info for a partitioned table.

        Selects the maximal visible partition key. PyODPS may enumerate
        partition metadata internally to determine the key.

        Args:
            table_name: Table name.
            project: Optional project override.
            schema: Optional schema override for 3-tier projects.

        Returns:
            Tuple of (payload dict, warnings list). The payload contains
            the partition key, its values and the source used.
        """
        table = self._get_table(table_name, project=project, schema=schema)
        definition = self._table_definition_from_table(table)
        return self._latest_partition_info_from_table(table, definition)

    def freshness_info(
        self,
        table_name: 'str',
        *,
        project: 'str | None' = None,
        schema: 'str | None' = None,
    ) -> 'tuple[dict[str, Any], list[str]]':
        """Get data freshness info for a table.

        Estimates freshness from the latest partition key when it contains
        a parseable timestamp, or from the table update time otherwise.

        Limitations:
            - The partition key timestamp can differ from the actual write time.
            - Resolving the latest partition may enumerate partition metadata.
            - Non-partitioned tables return limited freshness info.

        Args:
            table_name: Table name.
            project: Optional project override.
            schema: Optional schema override for 3-tier projects.

        Returns:
            Tuple of (payload dict, warnings list).
        """
        table = self._get_table(table_name, project=project, schema=schema)
        definition = self._table_definition_from_table(table)
        latest_payload, warnings = self._latest_partition_info_from_table(table, definition)
        return build_freshness_info(definition, latest_payload, warnings=warnings)

    def lineage_info(self, table_name: 'str') -> 'tuple[dict[str, Any], list[str]]':
        """Get table lineage info.

        **Currently unsupported** — ODPS lineage API is not accessible via pyodps.
        Returns a ``supported=false`` placeholder with a clear contract.

        When the API becomes available, this method can be updated without
        changing the CLI interface.

        Args:
            table_name: Table name.

        Returns:
            Tuple of (payload dict, warnings list). Payload contains
            ``supported: false`` and a message explaining the limitation.
        """
        table = self._get_table(table_name)
        definition = self._table_definition_from_table(table)
        return (
            {
                "table_name": definition.name,
                "supported": False,
                "lineage_source": "unavailable",
                "coverage": "unsupported",
                "upstream_tables": [],
                "downstream_tables": [],
                "limitation": "The current version does not integrate with the MaxCompute lineage API.",
            },
            ["The current version does not integrate with the MaxCompute lineage API, so lineage returns an explicit unsupported placeholder result."],
        )

    def list_projects(self) -> 'list[dict[str, Any]]':
        """List all projects accessible to the current user.

        Tries the unfiltered ``client.list_projects()`` call first (returns
        every project the principal has visibility into); falls back to an
        owner-filtered call when the unfiltered request is denied.

        Note: Only basic info (name) is returned to avoid triggering
        ``project.reload()`` which requires Read permission on each project.
        Use ``get_project_info`` for full details.
        """
        projects: list[dict[str, Any]] = []
        try:
            for project in self.client.list_projects():
                projects.append({"name": project.name})
        except Exception:
            try:
                owner = self._get_owner_display_name()
                for project in self.client.list_projects(owner=owner):
                    projects.append({"name": project.name})
            except Exception as exc:
                raise translate_odps_error(exc, "list_projects") from exc
        return sorted(projects, key=lambda item: item["name"])

    def list_schemas(self, *, project: 'str | None' = None) -> 'list[dict[str, Any]]':
        """List all schemas in a project.

        Args:
            project: Optional project override. Defaults to the configured project.

        Returns:
            List of schema info dicts.
        """
        target_project = project or self.project
        model = namespace_model(self, target_project)
        if model == "2-tier":
            raise two_tier_error(target_project)
        schemas: list[dict[str, Any]] = []
        try:
            for schema in self.client.list_schemas(project=target_project):
                schemas.append({
                    "name": schema.name,
                })
        except Exception as exc:
            msg = str(exc)
            normalized_message = msg.lower()
            if any(marker in normalized_message for marker in (
                "not 3-tier model project",
                "is not 3-tier",
                "does not use the 3-tier namespace model",
                "invalid database operations on two-tier model",
            )):
                if getattr(exc, "code", None) == "ODPS-0110061":
                    remember_namespace(self, target_project, "2-tier")
                raise two_tier_error(target_project) from exc
            raise translate_odps_error(exc, "list_schemas") from exc
        if model is None:
            remember_namespace(self, target_project, "3-tier")
        return sorted(schemas, key=lambda item: item["name"])

    def get_project_info(self, project_name: 'str | None' = None) -> 'dict[str, Any]':
        """Get detailed information about a project.

        Calls ``project.reload()`` to fetch full metadata including
        owner, creation time, and cluster info.

        Args:
            project_name: Project name. Defaults to the configured project.

        Returns:
            Dict with project metadata.
        """
        target = project_name or self.project
        try:
            project = self.client.get_project(target)
            # get_project 返回的对象需要 reload 才能获取完整属性
            # 访问属性会自动触发 lazy loading
            props = getattr(project, "properties", {}) or {}
            extended_props = getattr(project, "extended_properties", {}) or {}

            return {
                "name": project.name,
                "project_type": getattr(project, "type", None),
                "comment": getattr(project, "comment", None),
                "owner": getattr(project, "owner", None),
                "state": getattr(project, "state", None) or getattr(project, "status", None),
                "creation_time": _dt_to_iso(getattr(project, "creation_time", None)),
                "last_modified_time": _dt_to_iso(getattr(project, "last_modified_time", None)),
                "region": getattr(project, "region_id", None),
                "allow_3_tier": props.get("allow3tier") or extended_props.get("allow3tier"),
                "is_external_catalog_bound": props.get("isExternalCatalogBound") or extended_props.get("isExternalCatalogBound"),
            }
        except Exception as exc:
            raise translate_odps_error(exc, "get_project_info") from exc

    # Private methods for metadata handling

    def _get_table(self, table_name: 'str', *, project: 'str | None' = None, schema: 'str | None' = None):
        """Get ODPS table by name."""
        kwargs: dict[str, Any] = {"project": project or self.project}
        if schema:
            kwargs["schema"] = schema
        try:
            return self.client.get_table(table_name, **kwargs)
        except Exception as exc:
            raise translate_odps_error(exc) from exc

    def _table_stub(self, table) -> 'TableDefinition':
        """Create a minimal TableDefinition from table object (name only, no schema access)."""
        return TableDefinition(
            name=table.name,
            description="",
            columns=[],
            sample_rows=[],
            partitions=[],
            upstream_tables=[],
            downstream_tables=[],
            partition_columns=[],
            owner=None,
            created_at=None,
            updated_at=None,
            table_type="TABLE",
            size_bytes=None,
        )

    def _table_definition_from_table(self, table) -> 'TableDefinition':
        """Create a full TableDefinition from ODPS table object."""
        try:
            columns = [
                TableColumn(
                    name=column.name,
                    type=str(column.type),
                    comment=getattr(column, "comment", "") or "",
                )
                for column in getattr(table.table_schema, "columns", [])
            ]
            partition_columns = [
                TableColumn(
                    name=column.name,
                    type=str(column.type),
                    comment=getattr(column, "comment", "") or "",
                )
                for column in getattr(table.table_schema, "partitions", [])
            ]
            return TableDefinition(
                name=table.name,
                description=getattr(table, "comment", "") or "",
                columns=columns,
                sample_rows=[],
                partitions=[],
                upstream_tables=[],
                downstream_tables=[],
                partition_columns=partition_columns,
                owner=getattr(table, "owner", None),
                created_at=_dt_to_iso(getattr(table, "creation_time", None)),
                updated_at=_dt_to_iso(getattr(table, "last_data_modified_time", None)),
                last_metadata_modified_at=_dt_to_iso(getattr(table, "last_meta_modified_time", None)),
                table_type="VIRTUAL_VIEW" if getattr(table, "is_virtual_view", False) else "TABLE",
                size_bytes=(
                    int(getattr(table, "size", 0))
                    if getattr(table, "size", None) is not None
                    else None
                ),
                extra_metadata={"lifecycle": getattr(table, "lifecycle", None)},
            )
        except Exception as exc:
            raise translate_odps_error(exc) from exc

    def _table_head(self, table, *, limit: 'int') -> 'list[dict[str, Any]]':
        """Get first N rows from a table.

        Sample rows are best-effort enrichment for describe_table — an ODPS
        read failure (no permission, partition required, etc.) returns [].
        Unrelated Python bugs propagate so they don't silently degrade
        describe output.
        """
        try:
            reader = table.head(limit)
            rows = list(islice(reader, limit))
        except ODPSError:
            return []
        columns = [column.name for column in table.table_schema.columns]
        return [record_to_dict(columns, record.values) for record in rows]

    def _list_partitions(self, table, *, limit: 'int') -> 'list[str]':
        """List partition specs for a table.

        Best-effort: an ODPS metadata failure returns []. ValueError covers
        pyodps refusing to iterate non-partitioned tables. Unrelated Python
        bugs propagate.
        """
        try:
            partitions = list(islice(table.iterate_partitions(), limit))
        except (ODPSError, ValueError):
            return []
        return [str(partition.partition_spec) for partition in partitions]

    def _latest_partition_info_from_table(
        self,
        table,
        definition: 'TableDefinition',
    ) -> 'tuple[dict[str, Any], list[str]]':
        """Get latest partition info from ODPS table object."""
        latest_partition = self._max_partition_spec(table)
        if latest_partition:
            return build_latest_partition_info(
                definition,
                source="odps_get_max_partition",
                latest_partition_override=latest_partition,
                visible_partition_count=None,
            )

        partitions = self._list_partitions(table, limit=200)
        payload, warnings = build_latest_partition_info(
            definition,
            source="odps_iterate_partitions",
            partitions=partitions,
            visible_partition_count=len(partitions),
        )
        if definition.partition_columns and len(partitions) == 200:
            warnings.append("Only the first 200 visible partitions were inspected. For very large tables, verify the result in the MaxCompute console as well.")
        return payload, warnings

    def _max_partition_spec(self, table) -> 'str | None':
        """Get max partition spec from table using get_max_partition if available.

        TypeError indicates the kwarg isn't supported on this PyODPS version —
        fall through to the next signature. ODPSError / ValueError mean the
        server (or pyodps, e.g. on non-partitioned tables) couldn't compute
        it — best-effort returns None. Unrelated Python bugs propagate.
        """
        getter = getattr(table, "get_max_partition", None)
        if callable(getter):
            for kwargs in ({"skip_empty": True}, {}):
                try:
                    partition = getter(**kwargs)
                except TypeError:
                    continue
                except (ODPSError, ValueError):
                    partition = None
                text = partition_spec_text(partition)
                if text:
                    return text
        return None
