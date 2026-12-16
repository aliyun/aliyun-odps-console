# Scoped MaxCompute business commands

Use `{{cli}} agent manifest --json` to check the installed commands and modes. Retain the selected connection and exact resource. Parse the Envelope status first, then inspect the source, scope, coverage and cursor in `data`.

## Catalog, SQL and documentation

| Request | Command and evidence |
| --- | --- |
| Search visible projects | `catalog table search <keyword> --scope visible-projects --limit 20 --json`. Preserve each full object path. Reuse `data.pagination.next_cursor` with the same keyword and scope. Use `--scope project --project <project>` for explicit project scope. |
| Read exact metadata or freshness | `catalog table describe --stdin --json` or `catalog table freshness --stdin --json`. Supply up to 16 targets of one kind. Check each item's sections and errors. |
| Read one partition page | `catalog partition list <table> --project <project> --schema <schema> --limit 20 --json`. Optionally add one equality such as `--partition-filter "ds='20261126'"`. |
| Read one partition's modification times | `catalog partition get <table> --project <project> --schema <schema> --partition 'ds=20261126,hour=08' --json`. Supply every partition key. The metadata and data modification times can be null independently. |
| Check SQL compilation | `query validate --project <project> --schema <schema> --stdin --json`. Pass one statement on stdin. Read `data.analysis.valid` and the compilation source. Keep the same project, schema and SQL for `query cost`. |
| Find official documentation | `knowledge search <question> --limit 5 --json`. Open the cited document URL for the full text. |

Metadata input

```json
{"targets":[{"kind":"table","project":"analytics","schema":"default","name":"orders"}],"sections":["properties","structure","definition"]}
```

For table properties, `last_metadata_modified_at` is the source timestamp for the last metadata change, when available. `updated_at` tracks data modification and `created_at` tracks creation.

For freshness select `freshness` or `latest_partition`. Table modification time, latest observed partition and business data freshness provide separate evidence.

## Resource queries

Send structured requests using `--stdin --json` or `--file request.json --json`. Carry the original time window, region and filter into subsequent calls.

| Resource | Commands | Input |
| --- | --- | --- |
| Job runs, history and existing rules | `job list`, `job evidence` | For a project and window, `job list` reads ODPS FE instances by native `instance.start_time`. Use `--status running`, `--job-type SQL` or exact instance IDs as needed. Totals count instances visible to FE in that window. Preserve the returned cursor and scope, and keep retention coverage distinct from a zero result. Quota and `anchor:{project,instanceId}` use the observation index and warn about its coverage. For evidence, supply `target:{project,instanceId}` with `sections:["context"]` or `sections:["rules"]`. |
| Attribute a materialized view rebuild to its original job | `job evidence --stdin --json` | Supply `target:{project,instanceId}`, `sections:["mv-refresh"]`, and `view:{schema,name}`. The original whole-view `REBUILD` must name the project, Schema, and view, or use a two-part name with recorded Schema namespace settings. Use `refreshStatus` for the named view and `instance.status` for the original job. |
| Count bounded worker log response bytes without showing content | `job worker log <job> --first-worker --log-type stderr --size 128 --summary --json` | Select the first usable log ID on the named instance or pass an explicit verified log ID in place of `--first-worker`. The count covers only the bounded response body. The source request ID is reported when available. |
| Job counts, rankings and resource snapshots | `job count`, `job top`, `job snapshot` | Count uses `scope:"principal"` and a window. It reports the source statuses `terminated`, `failed`, and `cancelled` by default. Top takes a project, Quota or principal scope, a window, and `metric` of `cpu`, `memory`, `input_bytes` or `duration`. Snapshot requires a project or a compute Quota and a window. Set `status:"running"` for running samples. The source only reads the three minutes before the requested end. Keep its `sourceWindow` and compare request and usage at each returned `snapshotTime`. |
| Job metrics | `job metrics` | Select a project, Quota, or the authenticated account and pass a bounded window and metric IDs. |
| Compute Quota capacity and metrics | `quota list`, `quota get`, `quota metrics` | Use the exact Quota nickname and its parent for a child. For metrics, pass a bounded window and request CPU or memory. |
| Quota demand, capacity simulation, or configuration recommendations | `quota analysis demand`, `quota analysis assess`, `quota analysis recommend` | Use `--quota` for an existing pool or `--projects` for selected migration workloads. Add `--target-quota` to assess a migration to an existing pool. Use `--baseline HH:MM` for assessment, or `--target HH:MM=Nm` for a recommendation. Add `--allow-write` once authorized to submit analysis tasks. For a pending result, continue with `quota analysis resume <analysisRef>` and follow its scope and approval requirements. |
| Tunnel metrics and detail | `data tunnel metrics`, `data tunnel detail` | Shared Tunnel `default` metrics can use the authenticated tenant without a project. `slot_max` requires a project. Metrics require a bounded window and metric IDs. Set `summary: true` for sample extrema and endpoints, and check the source sampling period, unit and coverage. |
| Project identities and access evidence | `permission user list`, `permission grants list`, `permission can-i --source control-plane`, `permission table grants`, `permission role policy`, `permission user permissions` | Supply the exact project and relevant table, role, or user. User permissions preserve omitted source fields. `permission can-i --source control-plane` checks the current principal's table SELECT or DESCRIBE access. Use object grants and confirmed role policies as evidence of grant breadth. |
| Project permission inventory | `permission audit project`, `permission project trusted-projects list` | Send explicit `projects` and the requested `dimensions` to the audit command. It defaults to users, roles, trusted projects and selected privileged role memberships. Request tenant roles explicitly. Preserve per-dimension errors. |
| Billing | `billing estimate`, `billing instance get` or `billing settlement get` | Estimate takes `scope:{"kind":"principal"}` or an exact source project ID and whole billing days. Use `grain:"daily"` for daily fee-item evidence. Actual takes an exact instance or settlement record ID and cycle. Preserve the returned billing basis. |
| Storage size and recommendations | `storage usage`, `storage recommendations` | Usage takes a date (`yyyyMMdd`) and a table, schema or principal scope. For recommendations select a project summary with `scope:{kind:"project",name:<project>}` or a schema for itemized suggestions. |
| Auto-cluster and MV evidence | `optimize auto-cluster list`, `optimize auto-cluster recommendations`, `optimize materialized-view list`, `optimize materialized-view recommendations`, `optimize materialized-view recommendation-utility` | Use `project` for project-scoped data. Tenant auto-cluster inventory and MV recommendations accept `scope:"principal"`. Keep observed MV savings distinct from recommendation estimates. |
| Periodic task | `schedule maxcompute list`, `schedule maxcompute get`, `schedule maxcompute runs` | Supply the project and, when known, the exact schema. Omitting schema uses the source's project-level scope, not all schemas. Supply the exact task name for details and runs and the original time window for runs. |

## 补充的只读入口

用子命令的 `--help` 核对 JSON 示例。续页保留原对象和过滤条件。来源空页、访问拒绝和未部署分别报告。

| 场景 | MaxC 命令 |
| --- | --- |
| 函数、资源和 Package | `catalog function list`、`catalog function describe`、`catalog resource list/get`、`permission package list/get` |
| 项目控制面读取 | `project properties get`、`project status get`、`project default-quota get`、`network project egress list`、`recovery same-city check-support` |
| 外部项目 | `project external list/get`，使用独立目录 |
| 网络与镜像 | `network link list/get`、`network endpoint list` 读取当前连接地域。镜像用 `job image list --view custom` 或 `--view builtin`。 |
| 复制与容灾 | `recovery cross-region` 提供复制区域、清单、详情、趋势、表和分区。`recovery same-city` 提供容灾详情、AZ、表、分区和进度。读取时传精确项目。若 AZ 清单缺失，`recovery same-city zones` 可返回同项目容灾详情中的区级状态，并标记 `coverage.statusOnly=true`。 |
| 租户对象关联 | `tenant binding list --stdin`，使用 `section=object` 或 `section=project` 和原名称、对象类型 |
| 租户设置 | `tenant settings get [key]` 读取当前连接租户的设置，包括 `sql-ai-tuning`。`tenant settings set <key> --enabled true\|false --allow-write` 是管理员写操作，按现有写入审批处理。开启 `sql-ai-tuning` 会启用调优日报，调优项目在 MaxAgent 中配置。 |
| MaxAgent 定时任务 | `schedule maxagent list`、`schedule maxagent get`、`schedule maxagent runs`。详情与执行历史传准确任务 ID |
| 计算或 Tunnel Quota、计划与调度 | `quota list` 选 `kind`。计划、调度和路由用 `quota plan list/get`、`quota plan effective`、`quota schedule maxagent get` 和 `quota routing-rule list/get` |
| Tunnel 分组传输明细 | `data tunnel detail --stdin` |
| 计算计量与存储趋势、分区、建议依据 | `billing metering --stdin`、`storage trend --stdin`、`storage summary --stdin` 或 `storage compare --stdin`。计算计量的 `instances` 节可以传入精确的 `instanceId`，沿用原项目和窗口。 |
| 精确分区存储快照 | `storage partition get --stdin`，传 `project`、`schema`、`table`、`date` 和原始 `partitionName`。按回执区分命中、快照未收录和来源覆盖未知。 |
| 自动聚簇、物化视图、租户和项目权限 | `optimize auto-cluster get`、`optimize materialized-view get`、`permission audit project` |
| 指定项目的 MV 推荐详情 | `optimize materialized-view recommendations --view project-detail --stdin`。必填 `project`、推荐 `id` 和 `createDate`。从推荐清单对应条目的 `recommendDate` 取得日期。两个详情视图均使用该日期。 |
| SQL AI Tuning | `optimize sql stats`、`optimize sql savings-ranking` 或 `optimize sql top-jobs`，使用 `--stdin` 传北京时间业务日 `bizDate=yyyyMMdd`。来源按当前认证账号，无法限定单个项目。实际已上报 CU 净节省保持源单位。 |
| Tunnel 摘要 | `data tunnel metrics --summary slot/throughput/request --stdin --json`，从三种模式中选一种，输入准确 `project` 和/或 `quota` 与 `window`。只有同一采样点的分子和有效分母参与比率计算 |
| 精确作业诊断 | `job diagnose --stdin --allow-write --json` 接收原问题、原实例或 LogView 和所属项目，由 Gateway 返回证据与结论状态 |
| TopConsole 原生规则诊断 | 用户明确要求发起时，用 `job diagnose --stdin --allow-write --json` 提交 `{"source":"native_rules","project":"<原项目>","instance_id":"<原实例>"}`。保留诊断 ID 和来源回执。在受管会话内，原输入续查已接受的诊断任务。只读已保存规则时用 `job evidence --sections rules` |
| HGraph 参数和草案 | `optimize vector-index plan --stdin --json`，根据已核实的 DDL 和探查值离线计算 |

Use `start` and exclusive `end` for a time window. ISO timestamps with an explicit UTC offset identify an exact instant. For dates or ISO times without an offset, use `window.timezone` or set `TIMEZONE` to an IANA time zone. Supply an offset when local time is ambiguous or nonexistent. Pass continuations as `page.cursor` under the same request and keep its timezone consistent.

Use `billing daily-summary --stdin --json` for daily totals and grouped details from SumBillsByDate. Send whole source days with an exclusive end, an exact billing project ID or explicit principal scope, and one `groupBy` value of `fee_item` or `project`. A day with missing amounts keeps them unknown. Optional `topN` asks the source for grouped detail.

Both `billing estimate` and `billing daily-summary` require `TIMEZONE` to match the billing source's IANA zone. For a source that uses `Asia/Shanghai`, `"window":{"start":"2026-01-01","end":"2026-01-02","timezone":"Asia/Shanghai"}` selects one billing day. If supplied, `window.timezone` must match `TIMEZONE`. For `billing metering`, use ordinary time-window rules. `billing instance get` and `billing settlement get` use the source billing cycle and date as supplied.

When the BSS record lookup returns no entries, `billing settlement get` reads a page for the same product, account, and billing cycle. It returns only records that match the requested ID and confirmed account. Use `page.cursor` with the returned `nextCursor` and the original request, even when the current page contains no matches.

Use `job logview save <instance> --project <project> --kind source-xml --output source.xml --json` for the original XML. Select `source-entity` for JSON with the source XML, script and settings, `result` for LogView result JSON when its source permits export, or `worker-details` for the original LogView detail matrix with Job, Task and Worker records. These commands return attachment receipts with source request IDs.

For project controls, use `project list --view inventory --stdin --json` with a project name `prefix` or exact `quotaNickName`, and an optional page for a regional source project inventory. Use `permission user get --stdin --json` with the exact `project` and source `userId` for a single project user.

For project freeze or restore, read back `project status get --stdin --json` with `{"project":"<project>"}`. FE returns `FROZEN_BY_USER` for a user freeze, `FROZEN` for a system freeze, and `AVAILABLE` after restore. The status write receipt calls for an independent read-back.

Use `tenant get --stdin --json` with an empty JSON object for the tenant identifier and boolean settings. Use `permission user list --view registered --stdin` for registered accounts and `--view tenant` for tenant role assignments.

Use `optimize auto-cluster list --stdin --json` with a `project` and optional `table`, `timeBasis` (`fixed_window` or `since_created`), `sortField`, `order` (`asc` or `desc`) and `page`. Keep the original filters when following the cursor.

Set the MaxCompute OpenAPI endpoint with `MAXCOMPUTE_OPENAPI_ENDPOINT`. Supply only the deployment hostname and optional port. The FE endpoint is configured separately. OpenAPI calls use the current connection identity and require authorization. Set the BSS OpenAPI endpoint with `MAXCOMPUTE_BSS_ENDPOINT` and the MCP endpoint with `MAXC_MCP_ENDPOINT` using an `https://` URL. `billing instance get` or `billing settlement get` uses the deployment's `MAXC_BSS_PIP_CODE`. When a source is unavailable or the evidence is incomplete, report the exact missing result and retain the evidence already returned.

## Internal mode

Set `mode: internal` in the configuration file to run against a deployment that serves only the MaxCompute front end and Tunnel. In that mode `-h` listings drop every command whose every route needs public-cloud OpenAPI, BSS, the MCP gateway, or the Catalog-backed semantic service. The mode is read from configuration only; there is no flag or environment switch.

An NCS login turns the mode on without any extra setting: an `auth.external.process_command` (or legacy `auth.ncs.process_command`) whose command invokes `ncs`, and a legacy `provider: ncs` configuration, all resolve to internal mode. An explicit `mode` key in the configuration still wins, so `mode: public` keeps the full listing for an NCS login.

Hiding is presentation-only. A hidden command still parses and still runs when invoked by name, and reports its real source error. Use `agent manifest --json` for the authoritative list in internal mode: the top-level `availability` carries `mode`, `endpoint_overrides` and `hidden_commands`, and each command entry carries `availability.planes`, `availability.reachable` and `availability.listed_in_help`. In public mode the manifest adds only `"availability": {"mode": "public"}`.

Configuring the MaxCompute OpenAPI, DataWorks OpenAPI, BSS OpenAPI or MCP endpoint restores the corresponding commands to help. Catalog-backed semantic commands stay hidden in internal mode. A command stays listed as long as one of its backends is reachable.

Internal mode omits the region from signed OpenAPI requests. To call MaxCompute OpenAPI without a connection region, set `MAXCOMPUTE_OPENAPI_ENDPOINT`. Public mode still requires `auth.region_name` or `default_region`.

### Quota restore and project audit evidence

`quota get` accepts exact nicknames or supported internal names. Include `quota.level` as `primary` or `secondary` and `quota.parent` when the scope is known. Read configuration before any dependent metric call. `quota ha-restore plan --stdin --json` accepts exact Standard and HA primary nicknames in `source` and `target`, and an optional `timezone` such as `UTC+8`. It only reads the current state. Review each returned `nextStep` before invoking the existing approved write command and refresh the plan after every write.

For explicitly scoped project audit history, `permission audit project --stdin --json` supports `actionTrail` in `dimensions` and a matching `actionTrailWindow` with offset-qualified `start` and `end`. It returns caller-visible counts and source receipts, with pagination and permission gaps distinguished from an empty event set.
