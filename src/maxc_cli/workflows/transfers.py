"""Transfers operations."""

from pathlib import Path

from ..backends.tunnel.csv_codec import validate_csv_delimiter
from ..exceptions import (
    ValidationError,
)
from ..models import (
    AgentHints,
    Envelope,
    action,
)
from ..state.files import validate_download_output_path, validate_upload_input_path


def data_sample(
    self,
    table_name: 'str',
    rows: 'int' = 5,
    *,
    partition: 'str | None' = None,
    columns: 'list[str] | None' = None,
    project: 'str | None' = None,
    schema: 'str | None' = None,
) -> 'Envelope':
    (
        target_project,
        effective_schema,
        _cache_schema,
        target_table,
        qualified_name,
    ) = self._resolve_table_scope(table_name, project=project, schema=schema)
    if rows <= 0:
        raise ValidationError("`--rows` must be greater than 0.")
    table, sample_rows, sample_info = self.backend.sample_table(
        target_table,
        rows,
        partition=partition,
        columns=columns,
        project=target_project,
        schema=effective_schema,
    )
    sample_rows, masked_columns = self._mask_sensitive_rows(
        sample_rows,
        sample_info["schema"],
    )
    sample_warnings = list(sample_info.get("warnings") or [])
    if masked_columns:
        sample_warnings.append(
            f"Sensitive columns masked: {', '.join(masked_columns)}"
        )
    ds_data = {
            "table_name": target_table,
            "schema_name": effective_schema,
            "qualified_name": qualified_name,
            "rows": sample_rows,
            "returned_rows": len(sample_rows),
            "schema": sample_info["schema"],
            "applied_partition": sample_info["applied_partition"],
            "selected_columns": sample_info["selected_columns"],
        }
    ds_metadata = {
            "project": target_project,
            "schema": effective_schema,
            "requested_rows": rows,
            "requested_partition": partition,
            "requested_columns": columns or [],
        }
    envelope = Envelope(
        command="data.sample",
        status="success",
        data=ds_data,
        metadata=ds_metadata,
        agent_hints=AgentHints(
            actions=[
                action("data.profile", data=ds_data, metadata=ds_metadata),
                action("query", data=ds_data, metadata=ds_metadata),
            ],
            warnings=sample_warnings,
        ),
    )
    self.log("data.sample", envelope.status, envelope.metadata)
    return envelope


def data_profile(
    self,
    table_name: 'str',
    *,
    partition: 'str | None' = None,
    project: 'str | None' = None,
    schema: 'str | None' = None,
) -> 'Envelope':
    (
        target_project,
        effective_schema,
        _cache_schema,
        target_table,
        qualified_name,
    ) = self._resolve_table_scope(table_name, project=project, schema=schema)
    # Take the underlying sample_table call so we can surface the same
    # auto-partition warning that data.sample emits — profile_table
    # otherwise swallows it inside `sample_info`.
    _table, _rows, sample_info = self.backend.sample_table(
        target_table,
        rows=20,
        partition=partition,
        columns=None,
        project=target_project,
        schema=effective_schema,
    )
    _rows, masked_columns = self._mask_sensitive_rows(
        _rows,
        sample_info["schema"],
    )
    from ..backends.tunnel.samples import build_profile
    profile = build_profile(
        _table,
        _rows,
        applied_partition=sample_info["applied_partition"],
    )
    profile["table_name"] = target_table
    profile["schema_name"] = effective_schema
    profile["qualified_name"] = qualified_name
    profile_warnings = list(sample_info.get("warnings") or [])
    if masked_columns:
        profile_warnings.append(
            f"Sensitive columns masked: {', '.join(masked_columns)}"
        )
    dp_metadata = {
        "project": target_project,
        "schema": effective_schema,
        "requested_partition": partition,
    }
    envelope = Envelope(
        command="data.profile",
        status="success",
        data=profile,
        metadata=dp_metadata,
        agent_hints=AgentHints(
            actions=[
                action("query", data=profile, metadata=dp_metadata),
                action("meta.describe", data=profile, metadata=dp_metadata),
            ],
            warnings=profile_warnings,
        ),
    )
    self.log("data.profile", envelope.status, envelope.metadata)
    return envelope


def data_upload(
    self,
    table_name: 'str',
    file_path: 'str',
    *,
    partition: 'str | None' = None,
    create_partition: 'bool' = False,
    overwrite: 'bool' = False,
    delimiter: 'str' = ",",
    has_header: 'bool' = True,
    null_marker: 'str' = r"\N",
    block_size: 'int' = 10000,
    project: 'str | None' = None,
    schema: 'str | None' = None,
    dry_run: 'bool' = False,
) -> 'Envelope':
    local_file = Path(file_path).expanduser()
    if not local_file.is_absolute():
        local_file = self.cwd / local_file
    validate_csv_delimiter(delimiter)
    local_file = validate_upload_input_path(local_file)
    if block_size < 1:
        raise ValidationError("`--block-size` must be greater than 0.")
    if create_partition and not partition:
        raise ValidationError("`--create-partition` requires --partition.")
    (
        target_project,
        effective_schema,
        _cache_schema,
        target_table,
        qualified_name,
    ) = self._resolve_table_scope(table_name, project=project, schema=schema)
    result = self.backend.upload_table(
        target_table, str(local_file),
        partition=partition, create_partition=create_partition,
        overwrite=overwrite,
        delimiter=delimiter, has_header=has_header,
        null_marker=null_marker, block_size=block_size,
        project=target_project, schema=effective_schema,
        dry_run=dry_run,
    )
    result = dict(result)
    result.update(
        {
            "table_name": target_table,
            "schema_name": effective_schema,
            "qualified_name": qualified_name,
        }
    )
    metadata = {
        "project": target_project,
        "schema": effective_schema,
        "requested_partition": partition,
        "file_path": str(local_file),
        "overwrite": overwrite,
        "create_partition": create_partition,
        "delimiter": delimiter,
        "has_header": has_header,
        "null_marker": null_marker,
        "block_size": block_size,
    }
    if dry_run:
        actions = [
            action(
                "data.upload",
                data=result,
                metadata=metadata,
                effect="remote_write",
                confirmation_required=True,
                agent_allowed=False,
            )
        ]
        insights = [
            "Dry-run validated the table schema, every CSV row width, and "
            "all mapped value types without creating an upload session. "
            "Re-run without --dry-run to upload."
        ]
    else:
        actions = [action("data.sample", data=result, metadata=metadata)]
        insights = []
    envelope = Envelope(
        command="data.upload",
        status="success",
        data=result,
        metadata=metadata,
        agent_hints=AgentHints(
            actions=actions,
            warnings=result.get("warnings", []),
            insights=insights,
        ),
    )
    self.log("data.upload", envelope.status, envelope.metadata)
    return envelope


def data_download(
    self,
    table_name: 'str',
    output_path: 'str',
    *,
    overwrite: 'bool' = False,
    partition: 'str | None' = None,
    columns: 'list[str] | None' = None,
    limit: 'int | None' = None,
    delimiter: 'str' = ",",
    write_header: 'bool' = True,
    null_marker: 'str' = "",
    project: 'str | None' = None,
    schema: 'str | None' = None,
) -> 'Envelope':
    """Download a table or partition to a local CSV/TSV file via Tunnel.

    Args:
        table_name: Table name (schema.table or table).
        output_path: Local file path to write.
        overwrite: Replace an existing output file when True.
        partition: Required when table is partitioned.
        columns: Optional column subset; default = all columns in schema order.
        limit: Optional max rows; default = full partition / table.
        delimiter: Field delimiter (default ",").
        write_header: When False, suppress header row.
        null_marker: Token written for SQL NULL (default empty string).
        project: Target project; default = config's default_project.

    Returns:
        Envelope with table, applied_partition, output_path, rows_written,
        bytes_written, columns, truncated, warnings.
    """
    local_output = Path(output_path).expanduser()
    if not local_output.is_absolute():
        local_output = self.cwd / local_output
    validate_csv_delimiter(delimiter)
    local_output = validate_download_output_path(
        local_output,
        overwrite=overwrite,
    )
    if limit is not None and limit < 1:
        raise ValidationError("`--limit` must be greater than 0.")
    (
        target_project,
        effective_schema,
        _cache_schema,
        target_table,
        qualified_name,
    ) = self._resolve_table_scope(table_name, project=project, schema=schema)
    result = self.backend.download_table(
        target_table, str(local_output),
        overwrite=overwrite,
        partition=partition, columns=columns, limit=limit,
        delimiter=delimiter, write_header=write_header,
        null_marker=null_marker,
        project=target_project,
        schema=effective_schema,
    )
    result = dict(result)
    result.update(
        {
            "table_name": target_table,
            "schema_name": effective_schema,
            "qualified_name": qualified_name,
        }
    )
    metadata = {
        "project": target_project,
        "schema": effective_schema,
        "requested_partition": partition,
        "requested_columns": columns or [],
        "requested_limit": limit,
        "output_path": str(local_output),
        "overwrite": overwrite,
        "delimiter": delimiter,
        "write_header": write_header,
        "null_marker": null_marker,
    }
    envelope = Envelope(
        command="data.download",
        status="success",
        data=result,
        metadata=metadata,
        agent_hints=AgentHints(
            actions=[],
            warnings=result.get("warnings", []),
        ),
    )
    self.log("data.download", envelope.status, envelope.metadata)
    return envelope
