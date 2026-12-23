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

## Explain scheduling delays across cycles

For “what did this instance wait for?” use a single trace. For “why did this output finish later than yesterday?” compare two cycles. Prefer a known DataWorks instance ID. If the user only has a MaxCompute job, resolve it with its owning project and source XML. Do not infer a workspace from the project name.

```bash
{{cli}} dataworks instance trace --instance-id 1001 --user-agent "$UA" --json
{{cli}} dataworks instance compare --instance-id 1001 --reference-biz-date 2026-12-14 --user-agent "$UA" --json
{{cli}} dataworks instance compare --from-job "$JOB_ID" --project my_proj --user-agent "$UA" --json
{{cli}} dataworks instance compare --current-file current.json --reference-file reference.json --json
```

Use `--reference-dw-instance-id` for an exact reference, or omit the selector to try the preceding business day, the same weekday last week and then days 2 through 6. Use two complete trace envelopes for local replay. To save a report choose a new directory with `--report-dir`. Preserve the scope of access to the files. The command does not run or reschedule tasks.

If a schedule changed, DataWorks may return the new trigger time even for a previously completed instance. Prefer a trace saved before the change when attributing waits or identifying the earlier critical path. A change in scheduled completion time alone does not establish a performance gain.

Check `data.selection`, `data.basis`, `data.coverage`, `data.outcome`, warnings and partial errors. Distinguish the scheduled completion clock from elapsed time for backfills. A single node supports timing comparisons. An inconclusive match cannot justify an optimization estimate. If a read is denied, keep its original service evidence. Never interpret denied access as a missing baseline. Use `data.sla.breached` only with a verified baseline instance. A null value means the verdict is unknown. If the task succeeded but the baseline state is `pending`, recheck the same instance later. Check `data.sla.evidence` for the actual deadline and finish time. The current configuration alone cannot establish a historical breach. Report candidate gains as simulations limited by triggers and parallel branches. Only use independently verified project and job IDs for subsequent SQL diagnostics.

Start a comparison report with the verified outcome and the least work needed to improve it. In `data.stages`, `upstream_wait_sec` measures waiting for dependencies after the scheduled time. `trigger_gate_sec` measures waiting for the clock after dependencies finish. Neither is part of dispatch, resource queuing or execution.

Use `data.scenarios` to compare subsets of the top three candidates. The empty subset is the actual run. `data.minimal_task_ids` gives a smallest subset reaching `combined_net_saving_sec`. Keep existing improvements, count dispatch and queue changes together, and never add individual gains across branches. A null `margin_sec` means the projected deadline margin is unknown. When the target was scheduled after its confirmed deadline, `data.schedule_scenarios` can show alternative trigger times with upstream finishes and local durations held fixed. Treat these as separate estimates, never as schedule changes.

## Check quality without running a scan

```bash
{{cli}} dataworks quality scans --workspace-id 17 --table "$TABLE" --user-agent "$UA" --json
{{cli}} dataworks quality runs --workspace-id 17 --scan-id 5 --user-agent "$UA" --json
{{cli}} dataworks quality get --run-id 75 --user-agent "$UA" --json
```

The table filter can match multiple definitions. Select the intended scan and pass its `--scan-id` when listing runs. The latest workspace run can belong to another scan. Check the date, `data.run.workspace_id` and `scan_id`, then report the run status separately from `rule_statuses`. Missing rules or an empty run list cannot establish a quality pass. The CLI omits raw samples, task code and logs.
