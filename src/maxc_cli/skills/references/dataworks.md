# Inspect existing DataWorks resources

Check [API and resource access](dataworks-access.md). Select only the reads needed for the question. Each list request retrieves one page. Preserve the scope, filters and `--limit` with `--cursor` from `data.pagination.next_cursor`. Report partial coverage when `has_more` is unknown or true and there is no usable cursor.

Numeric IDs in these examples are illustrative. Replace them with verified IDs from the selected workspace, task, instance, scan and run.

## Choose a workspace

The public API lists tenant workspaces. Use `--tenant` only for a requested tenant inventory. An internal lookup requires `--member-id` with the verified member base ID, including any leading zeros or WB prefix. Never broaden a member request to a tenant inventory. Skip listing if the workspace ID is known.

```bash
{{cli}} dataworks workspace list --tenant --limit 10 --user-agent "$UA" --json
{{cli}} dataworks workspace get --workspace-id 17 --user-agent "$UA" --json
```

`workspace_id` identifies a DataWorks workspace. If you know the MaxCompute project, [check its engine binding](dataworks-access.md#public-cloud) before looking up tasks. A workspace display name or identifier alone cannot establish that mapping or prove table access.

## Trace a scheduled task

When [output history](command-patterns.md#trace-a-table-in-dataworks) already provides an instance ID, go directly to `instance get`. Otherwise match the task in the intended workspace and environment (`Prod` or `Dev`). Business dates use UTC+08:00 midnight for YYYY-MM-DD. For another timezone, pass the verified business-day boundary as a 13-digit Unix millisecond value. Omit `--status Failure` to include waiting or running instances.

```bash
{{cli}} dataworks task list --workspace-id 17 --env Prod --name "$TASK_NAME" --user-agent "$UA" --json
{{cli}} dataworks instance list --workspace-id 17 --env Prod --biz-date "$DATE" --task-id 42 --status Failure --user-agent "$UA" --json
{{cli}} dataworks instance get --instance-id 1001 --user-agent "$UA" --json
{{cli}} dataworks instance dependencies --instance-id 1001 --direction up --user-agent "$UA" --json
```

Check `data.instance` for the workspace, task, environment, run number and status. Inspect direct upstream instances for waiting dependencies or select `down` to check dependents. Their presence does not establish causality. Do not pass DataWorks IDs to MaxCompute jobs or MaxAgent schedules.

## Check quality without running a scan

```bash
{{cli}} dataworks quality scans --workspace-id 17 --table "$TABLE" --user-agent "$UA" --json
{{cli}} dataworks quality runs --workspace-id 17 --scan-id 5 --user-agent "$UA" --json
{{cli}} dataworks quality get --run-id 75 --user-agent "$UA" --json
```

The table filter can match multiple definitions. Select the intended scan and pass its `--scan-id` when listing runs. The latest workspace run can belong to another scan. Check the date, `data.run.workspace_id` and `scan_id`, then report the run status separately from `rule_statuses`. Missing rules or an empty run list cannot establish a quality pass. The CLI omits raw samples, task code and logs.
