# Changelog

## [0.13.10] — 2026-12-29

- Compare two jobs with `job compare` and inspect per-job compute usage with `job quota-usage`.
- Inspect a quota at a point in time with `quota distribution` and select aggregation, interval and threshold in `quota metrics`.
- Select project configuration sections and verbose details with `project get`. Group and filter Tunnel details by operation or table.
- Read role grants on individual objects through the SQL security interface.

## [0.13.8] — 2026-12-29

- Added native DataWorks periodic node planning, offline sync node creation and staged publication for internal and public environments. See [the shared workflow](docs/dataworks-authoring.md).

- Warn before the same-day scheduling cutoff, report differences between requested and published end times, and flag expired DataWorks instances that skip execution.
- Added function publication preflight and readback, SQL diagnostics and job queue timing details since 0.13.5.

## [0.13.5] — 2026-12-24

- Added `optimize sql credits --biz-date YYYYMMDD` for the caller’s actual SQL AI Tuning charges in a Beijing business day.
- Expanded tuning rows and daily summaries with CU, Credits, coverage, savings ratios and job identifiers. Complete weeks include decimal-string totals `weeklySavedCu` and `weeklyCredits` when each measure has seven values. Project ranking now accepts limits through 2147483647.
- Raised the three tuning history reads to 200 seconds. A timeout returns non-retryable `SQL_AI_TUNING_TIMEOUT` because the remote query may still be running. Other OpenAPI reads retain their existing timeout.

## [0.13.4] — 2026-12-23

- `permission execute --project PROJECT --command '…' --allow-write` submits one reviewed MaxCompute security command through the project authorization service. MaxAgent also requires approval.
- `job list --quota CHILD --parent PARENT` verifies the parent before filtering the observation index. Existing project and account scans are unchanged.

## [0.13.3] — 2026-12-23

- `job count` defaults to caller-visible FE instances by start time. Use one project or the current region. Successful tasks count as `terminated`. Partial coverage returns null totals and separate observed outcomes. A bounded scan reports ratios only over verified successful and failed instances, excluding cancellations. FE cannot distinguish submitted-only jobs.
- Use `--source observation --scope principal` for the previous GetJobCount index and its original time and status semantics.

## [0.13.2] — 2026-12-22

### Fixed
- DataWorks comparison timelines distinguish dispatch time from resource queue time. When the queue timestamp is missing, the SVG shows the total wait without assigning a cause.

## [0.13.1] — 2026-12-22

### Changed
- `dataworks instance compare` now separates upstream waits from scheduled waits, compares subsets of up to three candidate tasks and shows their projected completion times. A verified late schedule can also show the effect of moving only the target trigger. Reports lead with the baseline outcome and recommendations.

## [0.13.0] — 2026-12-22

### Added
- Inspect dependencies and wait times with `dataworks instance trace`. Compare two runs with `dataworks instance compare` using live instances or saved snapshots. Both commands report whether a verified DataWorks baseline was met and leave the verdict open while the baseline is pending.

## [0.12.1] — 2026-12-21

### Fixed
- Accept repeated `--table` arguments in the CLI entry point for `catalog table describe` and `catalog table freshness`. Use `catalog table describe --target-project NAME` to read properties for one or more exact projects without preparing a request document.

## [0.12.0] — 2026-12-21

### Changed
- Use business arguments for ordinary resource reads, writes, diagnostic requests, metadata batches, semantic annotations, package changes and vector planning. Existing structured inputs remain available to scripts. Mixing them with ordinary fields now reports a conflict.
- Discover required arguments, choices, repeatable fields, view-specific examples and confirmations in command help. SQL analysis modes only advertise applicable flags. `query submit` accepts the same `--schema` as `query run`.
- Filtered `job list` requests without dates use the last 24 hours. Repeat the response window with the cursor for subsequent pages. Unfiltered lists keep the existing default of 20 jobs.

### Fixed
- Add the first outbound address with `--from-empty` or remove the last one with `--clear`. Both list states must be explicit.
- Read existing parent and child allocations before creating or editing Quota plans. Accept both list and object schedule responses when planning HA restores.
- Include the zero elastic capacity settings required for new child Quotas when using the basic allocation flags.
- Recognize root Quotas when the service reports a zero parent ID and a placeholder nickname. Use the verified root for plans, schedules, capacity and metrics.
- Directly list endpoints, links, external projects and automatic materialized-view projects, or check same-city support without an empty request. Read all project properties with just `--project`.
- Reject ignored file, scope and pagination arguments. Clarify the lookup-only deployment requirement for storage estimates and retain explicit opt-in for new tasks.

## [0.11.0] — 2026-12-16

### Added
- Trace DataWorks table and column lineage and look up a table's output history with `catalog table lineage`, `catalog column lineage` and `catalog table outputs`.
- Use the read-only `dataworks` commands to find workspaces, inspect tasks, follow scheduled instances and their dependencies, and check existing data quality scans and runs. The bundled Skill explains how to request access and choose the correct workspace, schema and scan.
- Inspect semantic lineage, look up project audit history, and plan a Standard to HA Quota restore without applying changes.

### Fixed
- Read tables in non-default schemas with older PyODPS versions. Verify STS identities without a default project and resolve regional knowledge when no project is selected.
- Resolve scoped Quota names before reading plans and schedules. Distinguish rejected requests from transient connection failures.

### Changed
- Use OpenAPI endpoint terminology in CLI messages and document `MAXCOMPUTE_OPENAPI_ENDPOINT` as the primary setting. Existing endpoint aliases remain supported.
- Use the ODPS front end for project-scoped `job list` windows. The window filters on the FE instance start time and uses a new continuation cursor. Unfiltered status is the FE lifecycle, `submitted` is available only through the observation index, and `--job-type` matches native task types. The FE list does not provide execution start, duration, signature, input bytes, or unfiltered job type. Quota and same-signature history still use the observation index and report its coverage limits.

## [0.10.1] — 2026-12-09

### Fixed
- Accept table names that start with a digit, such as `1_10`, in `catalog table describe`, `catalog table freshness`, `catalog partition`, `data sample`, `data profile`, `data download`, `data upload`, and the FE table permission checks. Names that are only digits, and SQL fragments, are still rejected.
- Name the current command in error suggestions. The SQL AI Tuning, metadata cache, schema list, and function list suggestions now use `tenant settings get`, `catalog cache build`, `catalog schema list`, and `catalog function list` instead of the retired `meta` spellings.
- Name `agent mcp serve` in the MCP bridge description, client configuration example, startup banner, and server instructions. The retired `mcp serve` spelling no longer parses.

### Added
- Set `mode: internal` in the configuration to hide commands that need public-cloud OpenAPI, BSS, MCP, or the Catalog-backed semantic service from `-h` listings. Hidden commands still run when invoked by name. In that mode `agent manifest` reports the mode, the endpoint overrides, the hidden commands, and each command's planes and reachability. Set an endpoint override to list the commands that override reaches.
- Turn on internal mode automatically for an NCS login: an external or legacy NCS credential command that invokes `ncs`, and a legacy `provider: ncs` configuration, resolve to `mode: internal`. An explicit `mode` key in the configuration still wins.

### Changed
- Remove `allowed_operations` from the configuration and from every payload that echoed it (`auth whoami`, `auth login`, `agent context`). The value was only read from the configuration and copied into the response; nothing gated on it, so `["SELECT"]` misread as a write restriction. Existing `allowed_operations` keys in a configuration file are ignored. Write access is still decided by `--force` and reported in the `safety` block, whose own `allowed_operations` describes the current statement and is unchanged.
- Skip the connection-region check for signed OpenAPI and BSS calls in internal mode. A deployment without a region must set `MAXCOMPUTE_OPENAPI_ENDPOINT` (`MAXC_OPS_MAXCOMPUTE_ENDPOINT` as fallback); such a request carries no region. Public mode still requires `auth.region_name` or `default_region`.
- Use `MAXCOMPUTE_OPENAPI_ENDPOINT` to override the regional MaxCompute OpenAPI hostname. `MAXC_OPS_MAXCOMPUTE_ENDPOINT` remains a fallback during migration. Any bare hostname the deployment needs is accepted, optionally with a port; the regional public host is no longer required.
- Override the BSS host with `MAXCOMPUTE_BSS_ENDPOINT` (`MAXC_OPS_BSS_ENDPOINT` as fallback) and the MCP endpoint with `MAXC_MCP_ENDPOINT`. Signed and bearer sources report the host they used in `provenance`.
- Stop printing the `Internal mode: N command(s) ... are hidden from this listing` note in `-h` listings. Internal mode still leaves those commands out of the listing, they still run when invoked by name, and `agent manifest` still reports the mode, the endpoint overrides, the hidden commands, and each command's planes and reachability.

## [0.10.0]

### Fixed
- Require PyODPS 0.13.2 or newer for Catalog connections and native project writes with per-client retry control.
- Load configured TLS trust anchors explicitly for OAuth and remote MCP on Python runtimes that do not pick them up automatically.
- Return an empty recommendation utility with its source receipt when MaxCompute has no estimate for the requested project.
- Recover settlement records omitted by BSS's exact lookup by checking pages for the same account, product, and billing cycle.
- Validate the recommendation date before fetching materialized view recommendation details and accept both compact and ISO calendar dates.
- Preserve the Envelope command names and support existing scripts using `query <SQL>` (including `--mode cost` and `--mode explain`) and `meta describe`, `meta latest-partition`, `meta partitions`, `meta freshness`, `meta search`, and `meta list-tables`.
- Keep the `query cost` and `query explain` Envelope command names when legacy scripts put `--project` before the analysis subcommand.
- Use `aliyun maxc query cost` and `aliyun maxc query explain` for SQL analysis through the Alibaba Cloud CLI. The standalone `maxc` entry point also accepts the legacy `query --mode` syntax.
- Preserve `job submit`, `job task-detail`, `job task-summary`, `auth can-i`, `meta list-schemas`, and `meta search-columns`, including their Envelope command names. Mutating SQL submitted through `job submit` requires `--force --allow-write`.
- Honor the explicit installation directory passed to `agent skill path --dir`.
- Return a successful `no_data` result when the Quota demand service returns an empty analysis ID. Explain which CU history is needed and retain the source request ID.
- Use the same MaxC connection region for identity, data-plane calls, and signed OpenAPI operations. The Alibaba Cloud CLI profile supplies a region only when MaxC has none.
- Include the runtime dependencies for signed OpenAPI and structured writes in the release bundles.
- Report remote mutations as `remote_write` in the manifest summary, including writes that require confirmation.

### Added
- Analyze Quota demand, assess current capacity, and recommend CU allocations with `quota analysis`. Use `--projects` to size a new Quota or assess moving projects to an existing one. Continue a pending analysis with `quota analysis resume`.
- Resume a native job diagnosis with the original project, job ID, and `--diagnosis-id`. Pending receipts include a read-only continuation action with the original scope.

### Changed
- Use `MAXCOMPUTE_OPENAPI_ENDPOINT` to override the regional MaxCompute OpenAPI hostname. `MAXC_OPS_MAXCOMPUTE_ENDPOINT` remains a fallback during migration.
- Set `TIMEZONE` to the billing source's IANA zone for `billing estimate` and `billing daily-summary`. `MAXC_BILLING_SOURCE_TIMEZONE` is no longer read.
- Explicit writes require `--allow-write` in addition to operation-specific confirmation. This includes forced SQL, uploads, cancellation, and confirmed semantic package writes.
- Use `data tunnel metrics --summary` for Slot utilization, throughput, and request success ratios from the direct OpenAPI.
- Require `--allow-write` for live job diagnosis and `--force` plus an installation marker to remove a MaxC Skill.
- Use `job metrics`, `quota metrics`, `data tunnel metrics`, and `data tunnel detail` for operational metrics and details.
- Use `catalog cache build`, `catalog cache status`, and `catalog cache clear` for metadata cache maintenance. Pass `--build-id` to `catalog cache status` to inspect the latest build, or provide an ID to inspect a specific build.
- Manage MaxAgent schedules under `schedule` and create roles, schemas, and packages under their resource groups.
- Use `project description update`, `project properties get`, `project properties update`, and `project enable-schema` for project administration. Quota reads are available under the plan, schedule, and routing-rule groups. Use `permission table grants` to read table grants and `permission can-i` to check effective permissions.

### Removed
- Remove the `MAXC_OPS_PRIVATE_READS` client gate for registered MaxCompute OpenAPI actions. Service authorization and explicit write approval remain unchanged.
- Remove offline documentation search, `knowledge read`, and `MAXC_KNOWLEDGE_CORPUS_DIR`. Use hosted `knowledge search` and `knowledge ask`.
- Replace `quota history-demand`, `quota schedule effect`, and `quota schedule suggestion` with the complete `quota analysis` workflow.
- Replace the top-level `cache` group with `catalog cache`. Use `catalog cache status --build-id` for the former `cache build-status`.
- Remove the CLI `ops evidence` entry. Managed evidence is a Pi Skill script.

## [0.9.11] — 2026-11-26

### Added
- Set `MAXC_CONFIG` to reuse a configuration file across Agent sessions. Command help shows `--config` and its environment fallback.

## [0.9.10] — 2026-11-23

### Changed
- Record command usage in local files by default and start a short batch upload when the reporting interval has elapsed.

### Removed
- Remove the managed telemetry worker and its UDP receiver configuration.

## [0.9.9] — 2026-11-18

### Added
- Add `job diagnose --stream` for JSONL progress and results from the MCP Gateway. Streaming diagnosis may consume MaxAgent Credits.
- Add opt-out command usage telemetry for managed installations that configure the local worker.

### Changed
- Organize the bundled MaxCompute Skill around user workflows and scoped command discovery.

### Fixed
- Preserve literal plus characters in signed Catalog pagination cursors so project discovery can complete during login.

### Known issue
- Some Gateway connections can deliver diagnostic progress together with the final result or disconnect during a long-running streaming diagnosis.

## [0.9.8] — 2026-11-12

### Fixed
- Keep external credential providers shared across PyODPS option contexts instead of deep-copying their locks and credential caches.
- Separate result-reader timeouts from status polling. The top-level YAML configuration `result_read_timeout` defaults to 300 seconds and accepts positive integers; connections and status requests retain their short limits and network retries remain disabled. These are per-request limits, not an overall command deadline or a fix for an unresponsive result-export service.

## [0.9.7] — 2026-11-12

### Fixed
- Poll only the MCQA subquery status; never treat an accessible or successful outer session as proof that the subquery succeeded. Preserve known subquery IDs when older SDK responses omit them.
- Include status preflight and session reconstruction in the wait budget, bound status and result metadata requests, and restore SDK options and connection pools. Socket limits remain per-request, not a hard command deadline.
- Retry transient status requests without resubmitting SQL, retain composite job IDs on errors, and stop fetching results for cancelled queries.
- Avoid repeated SQL, LogView, timestamp and outer-session cost requests during MCQA polling. Preserve usable result LogView links.
- Paginate MCQA streaming results with one-row lookahead when the SDK reports an unknown count. Keep total_rows=-1 until the final page rather than reading the entire result merely to count it.

## [0.9.6] — 2026-11-12

### Fixed
- Scope MCQA v1 submission to the effective project and resume older jobs using their recorded session project, even when `auth.project` and `default_project` differ.
- Preserve typed session reconstruction failures, support the PyODPS 0.12.0 session exports, and avoid lazy timestamp lookups during reconstruction.
- Limit result-reader socket connect/read waits and Tunnel creation waits to 30 seconds, with network retries disabled within the reader scope. These are per-request limits, not an overall command deadline; Tunnel status retries remain SDK-controlled.
- Keep transport and permission failures as errors with the original job identity instead of returning diagnostic task text as successful query results. Preserve CSV parsing fallback and existing-job result recovery.

## [0.9.5] — 2026-11-06

This release includes the metadata and semantic namespace changes from 0.9.5b1.

### Changed
- Disable client-side result masking by default. Set `masking.enabled` to `true` in the CLI configuration to keep masking sensitive columns by name. MaxCompute server-side masking and CLI credential redaction continue to apply independently.

## [0.9.5b1] — 2026-10-26 (preview)

### Added
- `meta describe --metadata-only` returns complete live column/partition definitions without reading rows, listing partition values or falling back to cached schema.
- Expose verified account/principal identity and automatically resolve SemanticSpec namespace when it is provable from authenticated whoami results.

### Fixed
- Normalize bare DNS Catalog endpoints discovered by older PyODPS versions for semantic requests and metadata search, preserving explicit HTTP(S) routing and URL validation.

## [0.9.4] — 2026-10-21

### Fixed
- Return every `SHOW PARTITIONS` partition, including the first, as a row in the stable `partition` string column instead of treating the first partition as a CSV header.
- Return an empty, typed result for successful `SHOW PARTITIONS` with no partitions. Preserve result retrieval failures and paginate individual partitions correctly.

## [0.9.3] — 2026-10-21

### Fixed
- Classify SQL as read-only or requiring explicit write authorization; approved single statements are no longer rejected by an operation allowlist.
- Remove the SET execution-hint allowlist so approved writes can use vector and future server-supported parameters. SET keys do not change read/write classification; MaxCompute enforces permissions.
- Preserve schema scoping, SET syntax checks, one-statement force submission, and conservative hint-value redaction.

## [0.9.2] — 2026-10-14

### Fixed
- Accept an explicit `odps.default.schema` execution hint for approved data-plane DDL/DML, preserving the selected schema. Invalid schema identifiers and administrative SQL remain rejected.

## [0.9.1] — 2026-10-12

### Fixes

- Preserve missing MaxCompute SQLCost input estimates as null rather than zero.
  Consumers can reject incomplete cost estimates while accepting an explicit
  zero-byte estimate.

## [0.8.2] — 2026-10-09

### Fixes

- Completed queries no longer suggest waiting or checking job status.
- Preserve usable Logview links in JSON, text, Markdown, errors and cursor pages;
  redact access tokens from audit logs and persistent state.
- Count all accessible CSV fallback rows so pagination does not drop later pages.
- Preserve the original job and page when result fetching fails, and suggest
  retrying the result read without resubmitting SQL.

## [0.8.1] — 2026-10-09

### Fixes

- Accept case-insensitive credential fields in OAuth STS exchange responses.
- Apply a data command's `--project` before connection validation so a saved
  default project is optional. Missing projects return a retry template without
  opening a picker or replacing the identity.
- Derive a missing public data-plane endpoint from the profile/config region;
  preserve explicit endpoints and the region selected during connection setup.
- Add `auth login --reuse-auth` to configure a default connection with existing
  credentials, and `--odps-endpoint` as a wrapper-compatible endpoint alias.
  Connection setup preserves the credential provider and stores routing only.


## [0.8.0] — 2026-09-22

### Features

- Add `job task-detail`, `job task-summary`, `job workers`, and `job worker-log`
  for read-only task metrics and worker diagnostics. Preserve raw operator
  metrics and discover workers across stages; log requests default to 1 MiB.
- Include command discovery, samples, and the bundled Skill workflow. SQLRT
  subquery summaries direct callers to scoped task details instead of returning
  a session-wide summary.

### Fixes

- Merge all injected CA stores, including REQUESTS_CA_BUNDLE and CURL_CA_BUNDLE,
  with the standard trust store for enterprise TLS connections.


## [0.7.0] — 2026-09-20

### Features

- 新增 `kb ask` / `kb search`：通过 MaxCompute 知识库访问已授权知识源，
  结果字段原样透传。
- 新增 `mcp serve`：以 stdio 方式桥接 MaxCompute 工具到 MCP 客户端。

### Fixes

- 企业 TLS 拦截环境下 OAuth 与数据面不再报
  `CERTIFICATE_VERIFY_FAILED: unable to get local issuer certificate`：
  HTTPS 出口统一合并系统信任锚（certifi + 发行版 anchor + macOS 钥匙串
  根证书），用户显式设置的 `SSL_CERT_FILE`/`REQUESTS_CA_BUNDLE` 优先并入、
  不丢弃；证书校验强度不变。SSL 失败现在报告为 TLS 信任错误并给出可执行
  建议，不再误报网络故障。
- installer-contract 与 archive-compat shell e2e 在端点代理拦截新写文件
  直接执行的机器上不再挂死 pytest：按能力探测拆分安装阶段与最终直连验证，
  无法直连时显式 skip；相关 subprocess 全部加超时。

## [Unreleased]

- OAuth token and STS-exchange requests merge the OS trust store's root CAs
  into the TLS context, so sign-in keeps working behind corporate
  TLS-intercepting proxies whose roots are absent from the bundled public CA
  list. Certificate verification is never relaxed. SSL failures now report a
  TLS trust error with remediation steps instead of a generic connectivity
  suggestion.

## [0.6.1] — 2026-09-20

- Add `mcp serve`, which bridges the hosted MaxCompute MCP tool set onto stdio
  using the identity maxc already resolved, so an MCP client needs no second
  credential configuration. The bridge is implemented against the protocol
  directly (newline-delimited JSON-RPC 2.0) rather than with the `mcp` SDK, which
  would pull pydantic v2, anyio, uvicorn and starlette into a bundle that
  otherwise carries only PyYAML and pyodps. All tools are exposed, including
  destructive ones; each call's `readOnlyHint` / `destructiveHint` annotation is
  passed through unchanged so the connecting client can enforce them, and a
  startup banner on stderr states the exposure and the per-call credit billing.
  `agent manifest` reports the command as `remote_write`.

- Add `kb ask` and `kb search`, which answer MaxCompute product questions from
  documentation with citable `help.aliyun.com` sources. Access goes through the
  public MCP endpoint using a short-lived bearer minted from credentials already
  configured, so no second login is involved and no new dependency is added.
  Opt in with `mcp.enabled: true`; when disabled the commands fail with
  `FEATURE_UNAVAILABLE` rather than returning empty results, because an empty
  success reads as "the docs do not cover this". Report the capability through
  `agent context` as `capabilities.knowledge_base`.

- Degrade `query` / `job result` reads to the raw task-result text when the
  PyODPS CSV reader cannot parse a successful job's output (e.g. `SHOW INDEXES`
  returns JSON text whose embedded commas make field casting raise
  `list index out of range`). The envelope returns the verbatim result in a
  `result` column with `result_kind = "raw_task_result"` and an explanatory
  warning instead of failing; jobs whose task results are empty keep the
  original error translation.

## [0.6.0] — 2026-09-18

- Preserve opaque pagination tokens and reserved query characters when signing
  Catalog requests; distinguish authentication failures from permission denial.

- Add account-scoped `semantic` package management, complete versioned JSON export,
  reviewed diff/apply with draft revision guards, and verified publication.
- Keep local `meta semantic` annotations independent. Reject stale plans, unsafe
  file paths and automatic retry of uncertain writes.

## [0.5.4] — 2026-09-17

- Add `--odps-endpoint` and `--odps-region` aliases to proxy login so the Alibaba Cloud CLI wrapper does not consume MaxC routing flags. Prefer these aliases with `aliyun maxc`; retain standalone aliases.

## [0.5.3] — 2026-09-17

- Add explicit `auth login-proxy` for trusted credential-injecting egresses. Save only routing configuration, ignore local credentials, and send unsigned ODPS requests without conflicting authentication headers.
- Preserve online identity validation, atomic login replacement, local-only context and existing signing modes.

## [0.5.2] — 2026-09-01

### Features

- 公开 `query --force` 与 `job submit --force`，允许 Agent 在用户明确授权、
  project/schema/目标/影响均已核对后执行一条精确的 DDL/DML；默认仍只接受可证明
  为只读的 SQL。

### Security and Reliability

- `--force` 仅放行一条可识别的 DDL/DML，继续拒绝多语句、过程脚本、权限/账号
  管理、资源包管理和未知操作；包括具有数据面前缀的 `CHANGEOWNER`
  和授权/标签子句。统一识别 MaxCompute raw string，字符串中的引号或分号不再
  干扰单语句判断，也不能用于隐藏第二条写操作。报错、dry-run、cost、explain
  或建议动作本身不构成写入授权，写 SQL 的分析结果不会生成自动重放动作。
- 依据当前 MaxCompute SQL 契约支持 `CREATE OR REPLACE TABLE` 以及
  `LOAD INTO/OVERWRITE TABLE`，并对未证实的 `LOAD DATA` 语法失败关闭。
- 对 Envelope、纯文本、流式事件和审计记录中的 LogView 统一去除签名查询参数、
  fragment 与 URL userinfo；无法解析的 authority 失败关闭为固定脱敏占位符，
  避免临时访问令牌进入日志或最终回答。
- 公共 Skill 与运行时契约同步：Alibaba Cloud CLI 3.3.19+、云 API 调用复用
  session User-Agent、本地 context/manifest 语义、异步结果复用及原子输出覆盖规则。
- `query`/`job` 成功与提交响应中的 `safety.effective_hints` 反映实际发送给
  MaxCompute 的执行参数；只读兼容模式下未知 hint，以及已审查 key 上不符合
  预期布尔、数字或枚举域的值统一脱敏。

### Tests

- 增加单条 DDL/DML allowlist、多语句/权限操作拒绝、签名 LogView 脱敏及公开
  Skill 动态评测 Case 的回归覆盖。

## [0.5.1] — 2026-08-31

### Fixes

- 修复多个进程首次初始化同一状态目录时的创建竞态；并发创建不再误报
  `FileExistsError`，且仍通过 descriptor-relative、`O_NOFOLLOW` 和所有权检查
  保持原有安全边界。
- 隔离只读 SQL 门禁的 CLI 回归测试，不再依赖开发机已有认证配置，确保干净的
  Linux、Windows 和 Python 版本矩阵得到一致结果。

## [0.5.0] — 2026-08-31

### Breaking Changes

- 自动发现的工作区配置不再允许定义 `auth`；凭据配置必须位于用户级
  `~/.maxc/config.yaml`，或由用户通过 `--config` 显式选择。
- `data upload` 不再隐式创建缺失分区；必须显式传入
  `--create-partition`。
- 远程查询不再接受会造成重复提交歧义的自动重试参数；异步恢复统一使用
  `job_id`、`job wait` 和作用域绑定的 cursor。
- `agent_hints.next_actions` 只包含无需补参、无需确认且允许 Agent 自动执行的
  命令；完整候选及其 effect/confirmation 契约以 `actions[]` 为准。

### Features

- 新增由实时 parser 生成的 `agent manifest`，覆盖全部命令的参数、网络要求、
  凭据要求、副作用和输出形状。
- OAuth 登录、刷新和一次性 continuation 采用可恢复的结构化 Envelope；
  `agent context` 保持纯本地，`agent doctor --online` 才执行在线验证。
- `aliyun maxc` 可向本地 context 传递不含凭据的 profile 就绪提示；离线检查
  无需解析或注入 AK/SK/STS，也不会把“已配置”误写成“已认证”。
- Job 失败状态、等待流和结果读取统一返回可恢复的类型化错误；query/job cursor
  绑定 SQL、project、job 和本地 session，拒绝跨作用域复用。
- 读取已有 remote cursor 不再重新解析当前 MCQA v2 配置；配置在提交后发生变化时，
  仍按 cursor 中已绑定的 job/session 取回原结果，而提交专用参数会被明确拒绝。
- 查询超过同步等待预算时会保留请求的行数上限，并返回可直接执行的
  `job result --max-rows ...` 动作，续跑不会重新提交 SQL 或丢失分页意图。
- `query --output` 遇到异步 pending 时不再把控制 Envelope 写成结果文件；
  CLI 保留路径、格式与 overwrite 意图，并由 `job result --output` 在完成后
  原子发布真实结果。
- Upload 在创建 Tunnel session 前完成整文件校验，并从同一份 owner-private
  快照重放到 Tunnel；源文件在校验后被原地改写也不会改变远端提交内容。view
  下载恢复命令保留 project/schema/User-Agent 上下文。
- Upload 失败会区分 commit 未尝试与 commit 结果未知：前者明确无可见行并等待
  server-side session 过期，后者禁止盲目重传，避免重复 append/overwrite。
- 本地 metadata FTS 索引可重建且可在无 FTS5 的 SQLite 上降级运行。

### Security and Reliability

- 配置、OAuth、Job store、cache 和 audit 使用 owner-only、原子替换及跨进程锁；
  POSIX 使用 descriptor-relative I/O，Windows 使用受验证的路径 fallback。
- 外部凭据 helper 以 argv + `shell=false` 执行，拒绝工作区隐式激活和 shell
  pipeline；审计日志递归清除凭据、token 和 SQL 原文。
- SQL 执行采用 SELECT-only 正向允许列表，未知操作 fail closed；缺失分区创建、
  overwrite、cancel 和本地写入在 manifest/actions 中显式建模。
- `cache status`、`cache build-status` 和 semantic 读取使用不建库、不迁移、
  不改权限的零写快照；遇到活动 WAL 或无法证明一致性的并发变化时返回可恢复
  失败，不会静默读取陈旧数据。POSIX 读取直接绑定已验证文件描述符，避免路径
  被短暂替换后恢复所造成的 TOCTOU；Windows 路径由文件和父目录句柄锁定。
- Markdown/brief 只把可执行、允许 Agent 且无需确认的 action 展示为下一步，
  并在 `aliyun maxc` 分发中统一恢复命令的入口名称。
- 遗留 `session_override.yaml` 仅在用户明确执行配置写命令时迁移；context、
  doctor 和 session show 等读取不会创建或改写本地状态。配置、迁移 marker 和
  源文件删除按耐久顺序执行，解析或写入失败不会吞掉唯一一份旧配置。
- 实时 manifest 逐命令声明审计写入、输出目录预检和旧配置清理等隐式副作用；
  `agent context`、`agent manifest` 与离线 doctor 的确认零审计分支保持零写。
- 安装器增加目录穿越、链接、并发安装、校验和与原子切换防护；Python 最低版本
  统一为 3.9。
- PyInstaller 只打包 MaxC 实际使用的 PyODPS 核心路径，排除 pandas、NumPy、
  notebook、测试框架等可选生态，降低本地启动与发布包体积的不确定性。
- macOS release tar 在归档时剥离 AppleDouble、provenance、quarantine 等构建机
  扩展属性，避免把本机执行策略元数据传播给公共下载包。

### Tests and CI

- 增加全命令 manifest/runtime、OAuth 并发、状态文件耐久性、跨平台 fallback、
  输出格式、打包元数据及 AI-native 回归测试。
- 发布前门禁覆盖 Python 3.9/3.12、Windows 单元测试、wheel 安装和五平台
  PyInstaller smoke。

## [0.4.2] — 2026-06-02

### Features

- `job submit --dry-run`：预估 SQL 成本而不实际提交异步 job
- `data upload --dry-run`：校验表结构和 CSV 文件（列映射、行数、文件大小）而不上传数据

## [0.4.1] — 2026-06-02

### Features

- 统一设置 UserAgent，所有 ODPS 请求携带 `maxc-cli/{version}` 前缀，便于服务端区分请求来源

## [0.4.0] — 2026-06-01

### Breaking Changes

- `--help` 输出格式全面改为 aliyun CLI 风格，脚本如果 parse help 文本可能需要适配
- Agent skill 安装目录从 `maxcompute-cli-guidance` / `use-maxc-cli` 统一为 `maxc-cli`（旧目录自动清理）
- Claude Code skill 安装路径从 `~/.claude/plugins/maxc-cli` 改为 `~/.claude/skills/maxc-cli`

### Features

- **aliyun CLI 风格帮助输出**：版本头置顶、Commands/Arguments/Flags 三段式、`--long,-short` 格式、去掉 Sample/footer
- **`MAXC_CLI_NAME` 环境变量**：设置后控制 help/version/SKILL 模板中的程序名（例如 `MAXC_CLI_NAME="aliyun maxc"`），支持作为 aliyun CLI 子命令嵌入

### Bug Fixes

- `--help` / `-h` 现在正确路由到用户指定的子命令，而非总显示顶层帮助
- `--version` 不再重复输出版本头
- `session set/unset/show` 正确处理 `--config` 参数
- `query` 不再向 PyODPS `run_sql` 传递 `unique_identifier_id=None`

### Refactoring

- 所有平台 skill 安装目录统一为 `maxc-cli`
- `{{cli}}` 模板渲染由 `MAXC_CLI_NAME` 环境变量直接驱动，移除中间 key 映射层

### Tests & CI

- 新增 E2E subprocess 黑盒测试覆盖 `-h/--help/--version` 路由
- CI 流水线在 unit gate 后运行 e2e 测试
- 移除无效断言，替换为真实检查

### Docs

- 新增 agent-driven install guide（OSS 托管分发）

---

## [0.3.2] — 2026-05-26

### Bug Fixes

- `ExternalAuthConfig` import 路径修正
- `query`: 将 `odps.instance.priority` hint 传入 `run_sql` kwarg

---

## [0.3.1] — 2026-05-25

### Features

- **`agent skill` 六动词子命令**：`install`, `update`, `uninstall`, `list`, `diff`, `path` — 取代旧 `agent install-skill`
- **平台注册表** (`agent_platforms.py`)：支持 claude-code, cursor, windsurf, codex, qwen, qoder, qoderwork
- **全局 flag 位置无关**：`--json`, `--format`, `--config` 等可放在子命令后面
- **aliyun CLI 帮助格式初版**：Section 重命名、compact synopsis、Sample epilog、color subcommands
- **auth 自动重定向**：未认证时裸 `maxc` 或任意子命令自动跳转 `auth login`
- **auth 识别 external/ncs 认证**
- **ErrorPayload 增加 exit_code + context 字段**

### Bug Fixes

- `envelope failure` exit code 现在反映原始异常
- pre-release quality pass：修复 4 个 P0 阻塞 + 若干小修
- `meta --schema` 在 describe/latest/freshness/partitions 上生效
- `query` 检测 alias 时无 SQL 输入给出清晰错误
- `data`: JSON-safe Decimal/bytes、auto-create partition、reject views
- `backend`: pyodps fallback CSV reader 时恢复行数据
- `job`: OdpsNoSuchObject 正确 re-raise

### Refactoring

- 移除旧 `agent install-skill` 代码路径
- SKILL.md 使用 intent→command quick map + on-demand reference

### Tests & CI

- ruff + pytest `--cov-fail-under=70` 门禁
- SKILL 文档引用真实 CLI verb 校验

---

## [0.2.5] — 2026-05-19

### Features

- PyInstaller onedir 二进制构建流水线
- SKILL 新增 SQL generation references

### Refactoring

- 移除 `session_override` 优先级层，session set 直接写全局 config
- 简化 session_show/session_unset 逻辑
- `--format json` on errors 修正（agent surface 精简）

### Bug Fixes

- `pyodps>=0.12.0` 版本检查，不兼容时早期报错
- 遗留 `session_override.yaml` 自动迁移到全局 config

---

## [0.2.4] — 2026-05-09

### Features

- **`data upload`**：CSV/TSV 批量导入已有表（Tunnel API）
- **`data download`**：表/分区导出为 CSV/TSV
- `csv_parse_value` / `csv_format_value` / `csv_supported_type` 辅助函数

### Bug Fixes

- `data upload`: TableTunnel shim 构造、partition key 校验、extra header 列警告

---

## [0.2.3] — 2026-05-07

### Bug Fixes

- Python 3.9 兼容性修复
- External auth 健壮性改进

---

## [0.2.2] — 2026-04-27

### Bug Fixes

- Python 3.9 兼容性修复（release bump only）

---

## [0.2.1] — 2026-04-22

### Features

- **Catalog API 集成**：`auth login` 交互式项目选择器
- **External credential provider**：支持外部进程提供凭证
- **全局 `--format`**：markdown / brief / csv / ndjson
- **Semantic metadata**：`meta semantic set/get/list-missing`
- **Agent install-skill**：一键注册 SKILL 到各平台
- **NCS auth flow**
- **Client-side read-only**：DDL/DML 客户端拦截 + `--force` 旁路
- **`query --wait`**：替代旧 `--async/--timeout`，auto-promote 逻辑
- **`job wait --timeout`** / **`job list --limit`** / **`job result --cursor`**
- `auth can-i`：单表权限探测

### Bug Fixes

- 24+ 修复（error envelope、permission denied、session override、idempotency key、NCS token caching 等）

### Initial Release (0.1.x → 0.2.0)

- MVP：query, job, meta, auth, session, data sample, cache
- 模块化 backend 架构
- JSON envelope 输出协议
- SKILL.md agent guidance 体系
