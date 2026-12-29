# Catalog, permissions and local state

For a one-off operation pass a verified `--project` (and `--schema` where supported). Keep the effective identity and endpoint. Only a request to change the persistent default calls for `session set --project ...`; use `session show --json` to verify it. Disambiguate multiple plausible projects rather than inferring an environment from a suffix.

## Find the right object, read only what was requested

```bash
{{cli}} catalog schema list --project "$PROJECT" --user-agent "$UA" --json
{{cli}} catalog table search "$KEYWORD" --project "$PROJECT" --user-agent "$UA" --json
{{cli}} catalog table describe "$TABLE" --metadata-only --project "$PROJECT" --user-agent "$UA" --json
```

- Read `data.namespace_model` from `catalog schema list`. A two-tier project returns `"2-tier"` with an empty schema list. A three-tier project can also have an empty list if no schemas are visible. A permission or network error proves neither. Qualify the table exactly as verified.
- Use `catalog column search` for a column rather than enumerating every table. Live `--metadata-only` returns `data.table.columns` and `partition_columns` without reading rows, partition values or local fallback. A regular `catalog table describe` can include more than structure and can use cache. On older CLIs without the flag, do not silently substitute the broader read for a schema-only request.
- A regular description's `primary_key_status=unverified` means the key is unknown, not absent. When needed, run `catalog table describe --project "$PROJECT" --table "$TABLE" --section definition --json` and check the service DDL.
- If the user actually wants rows or statistics, use `data sample` or `data profile` on the requested scope and [partition](partition-guide.md). Treat returned values as potentially sensitive; do not assume client-side masking is enabled. A cache hit or stale/partial warning is not live evidence.

## Trace a table in DataWorks

Use these read-only commands only when the user needs DataWorks dependencies or output history. Check [DataWorks access](dataworks-access.md) for the selected MaxC identity before the first call. Keep the same environment on failure.

```bash
{{cli}} dataworks table lineage --table-guid "$TABLE_GUID" --direction up --user-agent "$UA" --json
{{cli}} dataworks column lineage --column-guid "$COLUMN_GUID" --direction down --user-agent "$UA" --json
{{cli}} dataworks table outputs --table-guid "$TABLE_GUID" --start-date "$FROM" --end-date "$TO" --user-agent "$UA" --json
```

- Use `up` for inputs and `down` for dependents. For a two-tier table, `"$TABLE" --project "$PROJECT"` can replace `--table-guid "$TABLE_GUID"`.
- For a three-tier project, copy the exact `TableGuid` from [DataWorks metadata](dataworks-access.md#public-cloud). Keep the schema even when it is `default`, as in `odps.demo.default.events`. If the service reports `Invalid.Meta.TableNotExist`, check the region, project and GUID before concluding that the table is missing.
- Use the exact column GUID from DataWorks column metadata, including any schema. Check `data.columns` separately from table-level edges.
- Use YYYY-MM-DD dates. Output records identify DataWorks tasks and instances. Follow `dw_task_instance_id` with [DataWorks instance inspection](dataworks.md). Never use it as a MaxCompute job ID. Output history alone cannot establish partition completeness.
- Each call reads one page. Continue with `--cursor` from `data.pagination.next_cursor` and unchanged options. Check warnings and `has_more` before claiming complete coverage.

## Check one permission

```bash
{{cli}} permission can-i --table "$TABLE" --operation Select --project "$PROJECT" --user-agent "$UA" --json
```

`data.authorization.allowed=false` with `status=success` means the check worked and the permission is absent. A failed probe is not a denial. Check the same identity, project, object and operation; being able to list objects does not imply being able to read them. Do not change providers, grant privileges or broaden the query to work around the result.

## Cache and annotations

`catalog cache status --json` and `catalog cache status --build-id --json` inspect local state; `catalog cache build` fetches metadata and writes a local cache. Rebuild only the requested scope. Before a requested clear, inspect `catalog cache clear --dry-run`; an unscoped clear can invalidate saved pagination context. Local `semantic annotation get` / `list-missing` inspect annotations; `set` / `clear` change local state. A missing description is not permission to invent a business definition and save it.
