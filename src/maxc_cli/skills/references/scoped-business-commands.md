# Scoped MaxCompute business commands

Use `{{cli}} agent manifest --json` to check installed commands and modes. Append `-h` to a command for its inputs and examples. Use `--json` for the response envelope. Retain the selected connection and exact resource. Check status first, then inspect the source, scope, coverage and cursor in `data`.

## Catalog, SQL and documentation

| Request | Command and evidence |
| --- | --- |
| Search visible projects | `catalog table search <keyword> --scope visible-projects --limit 20 --json`. Preserve each full object path. Reuse `data.pagination.next_cursor` with the same keyword and scope. Use `--scope project --project <project>` for explicit project scope. |
| Read exact metadata or freshness | `catalog table describe orders --project analytics --schema default --json` or `catalog table freshness orders --project analytics --schema default --json`. For a batch, repeat `--table` up to 16 times in one project and schema. Check each item's sections and errors. |
| Read one partition page | `catalog partition list <table> --project <project> --schema <schema> --limit 20 --json`. Optionally add one equality such as `--partition-filter "ds='20261126'"`. |
| Read one partition's modification times | `catalog partition get <table> --project <project> --schema <schema> --partition 'ds=20261126,hour=08' --json`. Supply every partition key. The metadata and data modification times can be null independently. |
| Check SQL compilation | `query validate --project analytics --schema default 'SELECT 1' --json`. Supply one SQL statement as an argument or pipe SQL text with `--stdin`. Read `data.analysis.valid` and the compilation source. Keep the same project, schema and SQL for `query cost`. |
| Find official documentation | `knowledge search <question> --limit 5 --json`. Open the cited document URL for the full text. |

For specific sections, repeat `--section` with one or more `--table` options.

```bash
{{cli}} catalog table describe --project analytics --schema default --table orders --section properties --section structure --section definition --json
{{cli}} catalog table freshness --project analytics --schema default --table orders --table users --section freshness --section latest_partition --json
```

For table properties, `last_metadata_modified_at` is the source timestamp for the last metadata change, when available. `updated_at` tracks data modification and `created_at` tracks creation.

For freshness select `freshness` or `latest_partition`. Table modification time, latest observed partition and business data freshness provide separate evidence.

## Resource queries

The examples below use `"$START"` and `"$END"` for the original inclusive start and exclusive end. Use whole-second ISO timestamps with offsets, such as `2026-01-01T00:00:00+08:00` and `2026-01-02T00:00:00+08:00`. Keep the region, scope, filters, limit and exact window when passing `nextCursor` back as `--cursor`. On commands offering legacy structured input, existing scripts can use `--stdin` or `--file` in place of business options. Keep the same view and omit any section already selected by the command path.

| Resource | Commands | Input |
| --- | --- | --- |
| Jobs in a child Quota | `job list --quota child --parent analytics --start "$START" --end "$END"` | Verify the parent, then filter the observation index by the child nickname. An empty result does not prove no jobs ran. |
| Job runs and history | `job list --project analytics --start "$START" --end "$END" --status running` | A project window uses ODPS FE `instance.start_time`. Filter with `--job-type SQL` or repeated `--instance-id`. Totals cover FE-visible instances in that window. Keep retention gaps distinct from zero results. `--quota analytics` and `--project analytics --anchor-instance "$JOB_ID"` use the observation index for up to seven days. Omit other filters with an anchor. |
| Compare two known job IDs | `job compare --project analytics --instance "$JOB_ID" --reference "$BASE_ID"` | The delta is current minus reference. A zero reference has no ratio. Compare signature, inputs and Quota before explaining a duration change. |
| Resource pressure during a job | `job quota-usage --project analytics --instance "$JOB_ID" --summary` | Omit the summary for aligned Unix-second samples. Empty samples or missing limits leave utilization unknown. Overlap with waiting alone cannot establish cause. |
| Priority breakdown at a sample | `quota distribution --quota analytics --at "$TIME" --project analytics --instance "$JOB_ID"` | Use an offset timestamp within 45 days. Check currentTime. The source may return the next minute. Omit both job flags for the Quota alone. |
| Read project settings | `project get --project analytics --section security` | Default reads the description. Use --key for one property. Repeat --section for selected settings or use --verbose for all. |
| Stored job evidence | `job evidence --project analytics --instance "$JOB_ID" --sections context,instance` | Request up to nine distinct sections. Inspect `data.sections` for individual statuses and results. Access denials and invalid responses preserve the command error and available evidence in `error.context.sections`. For stored results use `--sections rules` and check `data.sourceStatus`, `data.rules` and `data.coverage`. Empty rules do not prove health or prevent independent authorized timeline or history reads. |
| Attribute a materialized view rebuild to its original job | `job evidence --project analytics --instance "$JOB_ID" --sections mv-refresh --view-schema default --view-name daily_report` | Request this section alone. The original whole-view `REBUILD` must name the project, schema and view, or use a two-part name with recorded schema namespace settings. Use `refreshStatus` for the view and `instance.status` for the original job. |
| Count bounded worker log response bytes without showing content | `job worker log <job> --first-worker --log-type stderr --size 128 --summary --json` | Select the first usable log ID on the named instance or pass an explicit verified log ID in place of `--first-worker`. The count covers only the bounded response body. The source request ID is reported when available. |
| Job counts | `job count --scope principal --start "$START" --end "$END"` | Use `--project NAME` instead of `--scope principal` for one project. FE checks task outcomes once per instance. `terminated` counts successful runs. With partial coverage, use `outcomes` as observations only. Report ratios only from non-null `rates`. `--source observation` retains the legacy principal index. |
| Job rankings | `job top --project analytics --metric cpu --start "$START" --end "$END" --limit 5` | Select a project, Quota or principal scope. Other metrics are `memory`, `input_bytes` and `duration`. Use up to 31 days per comparison period. Above seven days inspect the merged Top N and per-window coverage. For shorter windows follow `nextCursor` even on empty pages. Report `coverage.unavailableMetricRows` separately. A missing metric is unknown. |
| Detected job anomalies | `job anomaly list --project analytics --start "$START" --end "$END" --type time --json` | Up to seven days by completion time. Follow nextCursor even for empty pages. sourceTotalCount is before local filters. Check unverifiedItems separately for missing end times. A running snapshot is historical. Empty results do not prove health or freshness. Use jobRef to investigate. |
| Resource snapshots | `job snapshot --project analytics --status running --start "$START" --end "$END"` | Use a project or compute Quota and up to one day. The source only reads the three minutes before the requested end. Keep its `sourceWindow` and compare request and usage at each `snapshotTime`. |
| Job metrics | `job metrics --project analytics --metric input_bytes --metric duration_p95 --start "$START" --end "$END"` | Other scopes include `--quota analytics` and `--scope principal`. Use the latter alone for an explicit account query. |
| Compute Quota capacity and metrics | `quota list --kind compute`, `quota get --name analytics --section detail`, `quota metrics --quota analytics --metric cpu --metric memory --start "$START" --end "$END"` | For a child, add `--parent NAME`. Use whole-minute boundaries at least two minutes apart. Optional `--aggregation avg --interval 300` uses five-minute averages. Explicit 60, 300 or 900 second intervals allow up to three days. Add `--summary` for bucket percentiles and coverage. With one metric, `--threshold 80` counts returned bucket seconds at or above 80 in the metric unit. This does not measure continuous saturation. |
| Quota demand, simulation and recommendations | `quota analysis demand --quota analytics --allow-write`, `quota analysis assess --quota analytics --baseline 07:00 --allow-write`, `quota analysis recommend --projects etl_a,etl_b --target 07:00=10m --allow-write` | Submit an analysis task only after authorization. Use `--quota` for an existing pool or `--projects` for selected migration workloads. Add `--target-quota` to assess a migration to an existing pool. For pending results continue with `quota analysis resume "$ANALYSIS_REF"` and follow the returned scope and approval requirements. |
| Tunnel metrics | `data tunnel metrics --quota default --metric throughput --start "$START" --end "$END"` | Shared Tunnel metrics can use the authenticated tenant without a project. Shared `slot_max` requires `--project`. Dedicated Quotas need `--parent`. Add `--summarize-series` for sample extrema and endpoints. Check sampling period, unit and coverage. |
| Project identities and access | `permission user list --project analytics`, `permission grants list --project analytics`, `permission can-i --source control-plane --project analytics --table orders --operation Select` | The control plane checks Select or Describe for the current principal. Use `permission table grants --project analytics --table orders` and `permission role policy --project analytics --role reader` to establish grant breadth. |
| User permissions | `permission user permissions --project analytics --user-name 'ALIYUN$alice'` | A single pair defaults to full. Use `--detail-level summary` to bound evidence. For 1–100 pairs repeat `--principal 'analytics:ALIYUN$alice'` with each original project and account. Check item failures. For truncated evidence retry only the `detailPrincipals` pairs with `--detail-level full`. Omitted fields remain unknown. |
| Project permission inventory | `permission audit project --project analytics --dimension trusted`, `permission project trusted-projects list --project analytics` | Repeat `--project` for up to ten projects and `--dimension` for multiple dimensions. Omit dimensions for users, roles, trusted projects and selected privileged role memberships. Request tenant roles explicitly with `--dimension tenantRoles`. Preserve per-dimension errors. |
| Billing | `billing estimate --scope principal --start 2026-01-01 --end 2026-01-02 --grain daily` | For one billing project use `--project-id ID` in place of `--scope principal`. Use whole billing days. For actuals use `billing instance get --instance-id "$INSTANCE_ID" --billing-cycle 2026-01` or `billing settlement get --record-id "$RECORD_ID" --billing-cycle 2026-01`. Preserve the returned billing basis. |
| Storage size and recommendations | `storage usage --date 20260101 --project analytics`, `storage recommendations --project analytics` | For usage select a project, add `--schema` or `--table` for narrower scope, or use `--scope principal` alone for the account. A project ranking includes currently visible schemas. Check `coverage.complete` and `coverage.failedSchemas`, preserve units and follow `--cursor` with unchanged date, scope and limit. Add `--schema` to recommendations for itemized suggestions. |
| Auto-cluster and MV evidence | `optimize auto-cluster list --project analytics`, `optimize auto-cluster recommendations --project analytics`, `optimize materialized-view list --project analytics`, `optimize materialized-view recommendations --project analytics`, `optimize materialized-view recommendation-utility --project analytics` | Tenant auto-cluster inventory and MV recommendations accept `--scope principal` in place of the project. Keep observed MV savings distinct from recommendation estimates. |
| Periodic task | `schedule maxcompute list --project analytics`, `schedule maxcompute get --project analytics --name daily_task`, `schedule maxcompute runs --project analytics --name daily_task --start "$START" --end "$END"` | Add the exact `--schema` when known. Omitting it selects the source's project-level scope, not all schemas. |

## 补充查询与诊断入口

用子命令的 `-h` 核对输入、枚举值和示例。续页保留原对象和过滤条件。来源空页、访问拒绝和未部署分别报告。发起诊断或写入前先确认已获得对应授权。

| 场景 | MaxC 命令 |
| --- | --- |
| 函数、资源和 Package | `catalog function list --project analytics`、`catalog function describe normalize_phone --project analytics`、`catalog resource list --project analytics`、`catalog resource get --project analytics --resource-name example`、`permission package list --project analytics`、`permission package get sales --project analytics`。 |
| 项目控制面读取 | `project properties get --project analytics`、`project status get --project analytics`、`project default-quota get --project analytics`、`network project egress list --project analytics`、`recovery same-city check-support`。 |
| 外部项目 | `project external list`、`project external get --project analytics`。外部项目使用独立目录。 |
| 网络与镜像 | `network link list`、`network link get --link example`、`network endpoint list` 读取当前连接地域。镜像用 `job image list --view custom` 或 `job image list --view builtin`。 |
| 复制与容灾 | 用 `recovery cross-region get --project analytics` 获取复制详情，同一命令组可查复制区域、清单、趋势、表和分区。用 `recovery same-city get --project analytics` 获取容灾详情，同一命令组可查 AZ、表、分区和进度。若 AZ 清单缺失，`recovery same-city zones --project analytics` 可返回同项目容灾详情中的区级状态，并标记 `coverage.statusOnly=true`。 |
| 租户对象关联 | `tenant binding list --section object --name example_link --type networklink`。按项目查时改用 `--section project` 和精确项目名。 |
| 租户设置 | `tenant settings get sql-ai-tuning` 读取当前连接租户的调优设置。省略键名可查看所有设置。`tenant settings set sql-ai-tuning --enabled true --allow-write` 是管理员写操作，按现有写入审批处理。开启后启用调优日报，调优项目在 MaxAgent 中配置。 |
| MaxAgent 定时任务 | `schedule maxagent list`、`schedule maxagent get --task-id "$TASK_ID"`、`schedule maxagent runs --task-id "$TASK_ID"`。复用清单返回的任务 ID。 |
| 计算或 Tunnel Quota、计划与调度 | `quota list --kind compute` 或 `quota list --kind tunnel`。查询计划用 `quota plan list --quota analytics`、`quota plan get --quota analytics --plan day` 和 `quota plan effective --quota analytics`。调度用 `quota schedule get --quota analytics`。路由用 `quota routing-rule list --quota-path 'parent#child'`，读取详情用 `quota routing-rule get --quota-path 'parent#child' --rule reporting`。 |
| Tunnel 分组传输明细 | `data tunnel detail --project analytics --metric request_detail --start "$START" --end "$END"`。窗口最多一天，起止时间对齐整分钟。加 `--group-by table --group-by operation` 分组，按已核实的表和操作加 `--table orders --operation download`。 |
| 计算计量与存储趋势、分区、建议依据 | `billing metering --project analytics --section instances --instance-id "$JOB_ID" --start "$START" --end "$END"` 沿用原项目和窗口。存储读取用 `storage trend --project analytics --start "$START" --end "$END"`、`storage summary --date 2026-01-01` 或 `storage compare --type size --begin-date 2026-01-01 --end-date 2026-01-02`。 |
| 当前账号单日存储类型分布 | 仅在明确查询当前地域账号范围时，用 `storage trend --scope principal --date 20261201`。按来源时区 `TIMEZONE` 取一个自然日，保留 `usage` 和 `unit`。`$sum` 是合计，不能再与各类型相加。 |
| 分层存储估算 | 已有建议用 `storage recommendations --project analytics`。按指定天数查估算用 `storage estimate --view project --project analytics --day-to-low-frequency 30 --day-to-long-term 90`，查表改用 `--view table`，传 `--table` 并核对 `--schema`。只读入口需要部署支持和 `MAXCOMPUTE_STORAGE_ESTIMATE_LOOKUP_ONLY_SUPPORTED=1`，不可用时停止。只有明确允许缺失时创建项目估算任务，才同时加 `--start-if-missing --allow-write`。未返回结果不能认定为零或已创建。 |
| 精确分区存储快照 | `storage partition get --project analytics --schema default --table orders --date 2026-01-01 --partition 'ds=20260101'`。保留原始分区名，按回执区分命中、快照未收录和来源覆盖未知。 |
| 自动聚簇、物化视图、项目权限 | `optimize auto-cluster get --project analytics --table orders`、`optimize materialized-view get --project analytics --name daily_report`、`permission audit project --project analytics`。 |
| 指定项目的 MV 推荐详情 | `optimize materialized-view recommendations --view project-detail --project analytics --recommendation-id "$ID" --create-date 2026-01-01`。从清单对应条目的 `recommendDate` 取得日期。两个详情视图均使用该日期。 |
| SQL AI Tuning | 当前账号当前地域，按北京时间业务日查询，不限定单项目。用 `optimize sql stats --biz-date 20260101 --include-daily-summary` 查项目和近七日汇总。将 stats 换为 `credits`、`savings-ranking` 或 `top-jobs` 时只保留日期，后两者可传 `--limit`。credits 只核对当日总额，不重复累加。历史查询可能需要 200 秒，遇到 SQL_AI_TUNING_TIMEOUT 不在本轮重试。 |
| Tunnel 摘要 | `data tunnel metrics --summary slot --project analytics --start "$START" --end "$END" --json`。可选 `slot`、`throughput` 或 `request`。按实际范围选择项目或 Tunnel Quota。只有同一采样点的分子和有效分母参与比率计算。 |
| 精确作业诊断 | 获授权后，用 `job diagnose "$JOB_ID" --project analytics --question "$QUESTION" --allow-write --json` 将原问题和实例交给 Gateway，可能消耗 MaxAgent Credits。也可用 `--logview-url "$LOGVIEW_URL"` 替代位置实例 ID。只传原始 HTTPS 链接，保留项目和原问题。对照作业用 `--reference-job PROJECT JOB_ID`，关联作业用 `--related-job PROJECT JOB_ID`，后者最多重复三次。 |
| TopConsole 原生规则诊断 | 用户明确要求发起时，用 `job rules "$JOB_ID" --project analytics --start --json`。保留诊断 ID 和来源回执。续查已接受的任务用 `job rules "$JOB_ID" --project analytics --diagnosis-id "$DIAGNOSIS_ID" --json`。只读已保存规则用 `job evidence --project analytics --instance "$JOB_ID" --sections rules`。 |
| HGraph 参数和草案 | `optimize vector-index plan` 根据已核实的 DDL 和探查值离线计算。替换下面示例的表、列、行数和维度。确认影子表和索引名未被使用。 |

```bash
{{cli}} optimize vector-index plan --base-table demo.embeddings --base-id-col id --base-vector-col embedding \
  --query-table demo.queries --query-id-col id --query-vector-col embedding --distance-type cosine \
  --top-k 10 --base-rows 1000000 --dim 128 --shadow-table demo.shadow --index-name demo_hgraph \
  --ddl-file embeddings.sql --json
```

## Time windows, billing and evidence

Use explicit UTC offsets for exact instants. For commands accepting dates or local timestamps, use `--timezone` where supported or set `TIMEZONE` to an IANA time zone. Supply an offset when local time is ambiguous or nonexistent. Keep the same time zone when paging.

Use `billing daily-summary --scope principal --start 2026-01-01 --end 2026-01-02 --group-by fee_item --json` for daily totals and grouped details from SumBillsByDate. For one billing project replace the scope with `--project-id ID`. Set `--group-by project` to group by project. Use `--top-n` to limit grouped detail. Missing amounts remain unknown.

Both `billing estimate` and `billing daily-summary` require `TIMEZONE` to match the billing source's IANA zone. For a source that uses `Asia/Shanghai`, set `TIMEZONE=Asia/Shanghai` and use `--start 2026-01-01 --end 2026-01-02` for one whole billing day. For `billing metering`, use ordinary time-window rules. Use the original `--billing-cycle` for instance and settlement lookups. Only instance lookups accept `--billing-date` within that cycle.

When the BSS record lookup returns no entries, `billing settlement get` reads a page for the same product, account, and billing cycle. It returns only records that match the requested ID and confirmed account. Use `--cursor` with the returned `nextCursor` and the original request, even when the current page contains no matches.

Use `job logview save <instance> --project <project> --kind source-xml --output source.xml --json` for the original XML. Select `source-entity` for JSON with the source XML, script and settings, `result` for LogView result JSON when its source permits export, or `worker-details` for the original LogView detail matrix with Job, Task and Worker records. These commands return attachment receipts with source request IDs.

For job queue waits, `job evidence --project analytics --instance "$JOB_ID" --sections timeline` reports the current `instance.queueLength` and `instance.waitingPosition` when available. Both may be zero after completion. Use `job logview save "$JOB_ID" --project analytics --output logview.json --json` for historical evidence. The optional `data.queueing` receipt preserves the archive's `taskStartTime`, `fuxiFirstResAssignTime`, `queueLength` and `waitPos` as provided. Check time units and event order before computing a wait. Missing fields leave that part unknown.

Use `project list --view inventory --prefix sales --limit 20 --json` for regional project inventory. Filter by exact Quota nickname with `--quota`. Use `permission user get --project analytics --user-id "$USER_ID" --json` for a single user.

For project freeze or restore, independently read back `project status get --project analytics --json`. FE returns `FROZEN_BY_USER` for a user freeze, `FROZEN` for a system freeze, and `AVAILABLE` after restore.

Use `tenant get --json` for the tenant identifier and boolean settings. The tenant ID cannot identify the main account for semantic packages. Use `permission user list --view registered` for registered accounts and `--view tenant` for tenant role assignments.

Use `optimize auto-cluster list --project analytics --table orders --time-basis since_created --json` for observations since creation. The default is `fixed_window`. Optional `--sort-field` and `--order asc` or `--order desc` select source ordering. Keep the original filters when following the cursor.

Set the MaxCompute OpenAPI endpoint with `MAXCOMPUTE_OPENAPI_ENDPOINT`. Supply only the deployment hostname and optional port. The FE endpoint is configured separately. OpenAPI calls use the current connection identity and require authorization. Set the BSS OpenAPI endpoint with `MAXCOMPUTE_BSS_ENDPOINT` and the MCP endpoint with `MAXC_MCP_ENDPOINT` using an `https://` URL. `billing instance get` or `billing settlement get` uses the deployment's `MAXC_BSS_PIP_CODE`. When a source is unavailable or the evidence is incomplete, report the exact missing result and retain the evidence already returned.

## Internal mode

Set `mode: internal` in the configuration file to run against a deployment that serves only the MaxCompute front end and Tunnel. In that mode `-h` listings drop every command whose every route needs public-cloud OpenAPI, BSS, the MCP gateway, or the Catalog-backed semantic service. The mode is read from configuration only; there is no flag or environment switch.

An NCS login turns the mode on without any extra setting: an `auth.external.process_command` (or legacy `auth.ncs.process_command`) whose command invokes `ncs`, and a legacy `provider: ncs` configuration, all resolve to internal mode. An explicit `mode` key in the configuration still wins, so `mode: public` keeps the full listing for an NCS login.

Hiding is presentation-only. A hidden command still parses and still runs when invoked by name, and reports its real source error. Use `agent manifest --json` for the authoritative list in internal mode: the top-level `availability` carries `mode`, `endpoint_overrides` and `hidden_commands`, and each command entry carries `availability.planes`, `availability.reachable` and `availability.listed_in_help`. In public mode the manifest adds only `"availability": {"mode": "public"}`.

Configuring the MaxCompute OpenAPI, DataWorks OpenAPI, BSS OpenAPI or MCP endpoint restores the corresponding commands to help. Catalog-backed semantic commands stay hidden in internal mode. A command stays listed as long as one of its backends is reachable.

Internal mode omits the region from signed OpenAPI requests. To call MaxCompute OpenAPI without a connection region, set `MAXCOMPUTE_OPENAPI_ENDPOINT`. Public mode still requires `auth.region_name` or `default_region`.

### Quota restore and project audit evidence

`quota get --name analytics` accepts exact nicknames or supported internal names. Add `--level primary` or `--level secondary` and, for a child, `--parent NAME` when known. Read configuration before dependent metric calls. `quota ha-restore plan --source standard_pool --target ha_pool --timezone UTC+8 --json` takes the exact Standard and HA primary nicknames. It only reads current state. Review each returned `nextStep` before invoking the approved write command and refresh the plan after every write.

For explicitly scoped project audit history use `permission audit project --project analytics --dimension actionTrail --start "$START" --end "$END" --json`. Supply an offset-qualified window of at most 24 hours within the last 30 days. Preserve caller-visible counts and source receipts. Distinguish pagination and permission gaps from an empty event set.
