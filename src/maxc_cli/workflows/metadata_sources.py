"""Metadata operations that select between FE and the virtual Catalog POP source."""

import re
from typing import Any

from ..backends.fe.errors import translate_odps_error
from ..backends.fe.meta import MetaMixin
from ..backends.fe.resources import FE, table_definition
from ..backends.pop.client import configured_openapi_endpoint
from ..exceptions import BackendConnectionError, FeatureUnavailableError, MaxCError, ValidationError
from .operation_sources import OperationSources


def describe_table_definition(self, table, *, project, schema=None):
    """Read the service's current table definition from SHOW CREATE TABLE.

    Args:
        table: Exact table identifier.
        project: Project that owns the table.
        schema: Schema that owns the table, when enabled.
    """
    parts = [part for part in (project, schema, table) if part is not None]
    if not table or not project or any(not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_-]*", part) for part in parts):
        raise ValidationError("Use exact project, schema and table identifiers for SHOW CREATE TABLE.")
    api = OperationSources(self)
    if project.upper() == "SYSTEM_CATALOG":
        response, source = api.maxcompute("GetTableInfo", f"/api/v1/projects/{project}/tables/{table}",
                                          query={"schemaName": schema})
        if any(response.get(key) not in (None, value) for key, value in (
            ("name", table), ("projectName", project), ("schema", schema),
        ) if value is not None):
            raise FeatureUnavailableError("The source returned a different table for its DDL definition.")
        ddl = response.get("createTableDDL")
        if not isinstance(ddl, str) or not ddl.strip() or len(ddl.encode("utf-8")) > 1024 * 1024:
            raise FeatureUnavailableError("The source did not return a bounded DDL definition.")
        return {"ddl": ddl, "source": source}
    try:
        definition = table_definition(self.client, project, schema, table)
    except MaxCError:
        raise
    except Exception as exc:
        raise translate_odps_error(exc, "SHOW CREATE TABLE") from exc
    source = api.provenance("SHOW CREATE TABLE", service=FE)
    return {"ddl": definition, "source": source}


def list_schemas(self, *, project: 'str | None' = None) -> 'list[dict[str, Any]]':
    """Select the owning source for the requested project's schemas."""
    target_project = project or self.project
    if (
        target_project and target_project.upper() == "SYSTEM_CATALOG"
        and configured_openapi_endpoint()
    ):
        # The configured POP source exposes this virtual catalog. The
        # project API used by PyODPS treats it as a tenant-owned project.
        data, source = OperationSources(self).maxcompute("ListSchemas", "/api/v1/projects/SYSTEM_CATALOG/schemas")
        rows = data.get("schemas")
        if data.get("marker") or not isinstance(rows, list) or any(
            not isinstance(row, dict) or row.get("projectName") != "SYSTEM_CATALOG"
            or not isinstance(row.get("name"), str) or not row["name"]
            for row in rows
        ):
            raise BackendConnectionError(
                "The source returned an invalid system catalog schema list.",
                context={"action": "ListSchemas", "requestId": source["requestId"]},
            )
        return sorted(({"name": row["name"]} for row in rows), key=lambda row: row["name"])

    return MetaMixin.list_schemas(self, project=project)
