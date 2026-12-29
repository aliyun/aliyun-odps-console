# maxc-cli

使用 Alibaba Cloud CLI 控制 MaxCompute 云产品。`aliyun maxc` 提供
MaxCompute 元数据、SQL、作业、权限和数据传输等数据面操作。公共云 Skill
名称为 `alibabacloud-maxcompute-cli`。

## 快速开始

### 公共云（推荐）

```bash
# aliyun maxc 需要 Alibaba Cloud CLI >= 3.3.19
aliyun version

# OAuth 是交互式登录的首选方式，不需要把长期 AK/SK 放进命令行
aliyun maxc auth login --oauth --json

# 本地检查与在线就绪检查是两个独立步骤
aliyun maxc agent context --json
aliyun maxc agent manifest --json
aliyun maxc agent doctor --online --json

# 发现并查询数据
aliyun maxc catalog table search "销售" --json
aliyun maxc catalog table describe schema.table --json
aliyun maxc query cost "SELECT * FROM schema.table WHERE ds='20260415'" --json
aliyun maxc query run "SELECT * FROM schema.table WHERE ds='20260415'" --json
```

支持自升级的非 Homebrew Alibaba Cloud CLI 3.3.5+ 可在用户确认后运行
`aliyun upgrade`；更早版本、Homebrew 安装或缺失 CLI 请按官方安装方式更新。

如果 Alibaba Cloud CLI 扩展不可用，或明确需要 PyPI 版本，可使用独立入口。
独立入口要求 Python 3.9 或更高版本：

```bash
python3 -m pip install --upgrade maxc-cli
maxc auth login --oauth --json
maxc agent doctor --online --json
```

已有 Alibaba Cloud CLI OAuth profile、环境变量、STS 或外部凭证进程时，
先运行 `auth whoami --json` 验证当前身份，不要无故覆盖现有认证。

### 跨会话复用配置

在 Agent 启动环境中，将 `MAXC_CONFIG` 设为持久化目录内可信配置文件的绝对路径。
每个会话继承该变量后都可以读取同一个配置文件。

```bash
export MAXC_CONFIG="/path/to/persistent/maxc/config.yaml"
maxc agent context --json
maxc auth whoami --json
```

配置文件按 `--config`、`MAXC_CONFIG`、默认配置发现的顺序选择。`auth login`、
`auth logout` 和 `session set` 等写入命令也使用选中的文件。

## 命令与参数

从 `aliyun maxc -h` 进入命令树，逐级追加 `-h` 即可查看当前版本的用法。末级帮助会列出必填参数、取值、不同视图的调用方式和示例。独立入口把 `aliyun maxc` 换成 `maxc`。

```bash
aliyun maxc project properties get --project my_proj
aliyun maxc data preview --project my_proj --schema default --table orders --limit 5
aliyun maxc job list --project my_proj --status running
aliyun maxc catalog table freshness --project my_proj --table orders --table users
aliyun maxc permission can-i --source control-plane --project my_proj --table orders --operation Select
aliyun maxc storage estimate -h
```

普通操作直接传业务参数。多项输入按帮助重复相应参数。旧脚本仍可选择原来支持的请求文件或标准输入，不能同时传入同一请求的业务字段。SQL、CSV、DDL 和导出的语义草稿是业务内容，仍可使用对应的文件选项。涉及写入时，先确认目标、影响范围和版本，再按帮助传入授权与确认参数。

`job list` 不带过滤条件时沿用原有列表。添加状态、配额等过滤条件且省略时间时，首次查询覆盖最近 24 小时。续页时将响应里的 `metadata.window.start` 和 `metadata.window.end` 作为 `--start` 和 `--end` 传回，保持过滤条件及页大小不变。

`storage estimate` 默认只读。部署确认支持只读查询并设置 `MAXCOMPUTE_STORAGE_ESTIMATE_LOOKUP_ONLY_SUPPORTED=1` 后才可使用该模式。只有得到创建估算任务的授权，才可以显式传入 `--start-if-missing --allow-write`。

| 命令组 | 常见用途 |
|---|---|
| `query`、`job` | 执行、提交或分析 SQL，跟踪作业和诊断 |
| `catalog`、`data`、`semantic` | 查元数据、缓存、预览和传输数据、管理语义包 |
| `project`、`tenant`、`permission` | 项目和租户设置、身份、角色及授权 |
| `quota`、`billing`、`storage`、`optimize` | 管理资源、核对成本和检查优化建议 |
| `network`、`recovery`、`schedule`、`dataworks` | 网络、容灾、调度及 DataWorks 只读查询 |
| `auth`、`session`、`knowledge`、`agent` | 认证、会话、文档检索和 Agent 工具 |

普通命令支持 `--json` 输出 Envelope v2.0 结构化响应。对 Agent 而言应优先
使用 `--json`。CSV/NDJSON 结果行和 `job wait --stream` 生命周期事件使用各自的记录格式。

`aliyun maxc job diagnose <job_id> --stream --allow-write` 使用当前 MaxCompute 身份调用 MCP Gateway，
实时输出 JSONL 进度和最终诊断。模型分析可能消耗 MaxAgent Credits。

0.9.0 起支持已注册函数的目录与详情查询：

```bash
aliyun maxc catalog function list --project <project> --prefix <prefix> --limit 20 --json
aliyun maxc catalog function describe <alias> --project <project> --json
```

三层项目可加 `--schema`；详情参数使用裸函数别名。列表有界分页，详情保留
类名和原始资源引用，不下载资源内容，也不推断签名或 Python 版本。
按作者文档确定调用契约后，复用现有 SQL 成本、执行和作业命令引用函数。
具体流程见 [已注册函数](src/maxc_cli/skills/references/registered-functions.md)。

## DataWorks 血缘、调度与质量查询（试用）

查询依赖关系和 DataWorks 记录的历史产出需要对应的 OpenAPI 与资源读取权限。普通表描述、分区和新鲜度命令不会附带查询 DataWorks。

```bash
aliyun maxc catalog table lineage events --project my_proj --direction up --json
aliyun maxc catalog column lineage --column-guid odps.my_proj.events.id --direction up --json
aliyun maxc catalog table outputs --table-guid odps.my_proj.events --start-date 2026-12-14 --end-date 2026-12-15 --json
```

- 上游用 `up`，下游用 `down`。两层表可用表名加项目，三层表需从 DataWorks 获取准确的 `--table-guid`。GUID 与表名、项目参数互斥。
- 一次读取一页，默认 10 条，最多 100 条。将 `data.pagination.next_cursor` 原样传给 `--cursor`，保持其他条件不变。检查 `has_more` 和告警。历史产出最多翻到第 30 页，可缩小日期范围或用 `--task-id` 筛选。
- `dw_task_instance_id` 标识 DataWorks 调度实例。历史产出记录不能单独证明目标分区完整，也不能用于枚举所有已配置的产出任务。
- 公共云使用当前地域的 DataWorks 端点，血缘、产出、智能基线和工作空间详情用 2020-05-18，空间列表、任务、实例和质量用 2024-05-18。弹内使用 2020-09-18，仅在显式配置 `MAXCOMPUTE_DATAWORKS_ENDPOINT` 后调用，值为获准的主机名和可选端口。失败时不跨环境重试。

公共云查询租户工作空间需要明确给出 `dataworks workspace list --tenant`。弹内按成员查询用 `dataworks workspace list --member-id <工号>`，保留 WB 前缀和前导零。两种范围不能互相替代。下面的数字均为示例，按上一步返回的实际 ID 替换。

```bash
aliyun maxc dataworks workspace get --workspace-id 17 --json
aliyun maxc dataworks task list --workspace-id 17 --env Prod --name events --json
aliyun maxc dataworks instance list --workspace-id 17 --env Prod --task-id 42 --biz-date 2026-12-15 --status Failure --json
aliyun maxc dataworks instance get --instance-id 1001 --json
aliyun maxc dataworks instance dependencies --instance-id 1001 --direction up --json
aliyun maxc dataworks quality scans --workspace-id 17 --json
aliyun maxc dataworks quality runs --workspace-id 17 --scan-id 5 --json
aliyun maxc dataworks quality get --run-id 75 --json
```

`--biz-date` 接受北京时间零点对应的日期，其他时区可传入已确认的业务日零点毫秒时间戳。已知产出实例可直接用 `instance get`。质量扫描 ID 与运行 ID 分开使用，核对运行状态与规则状态。查询不会启动扫描、补数据或返回任务代码、日志和质量样本。详见[授权](src/maxc_cli/skills/references/dataworks-access.md)和[排查指引](src/maxc_cli/skills/references/dataworks.md)。

### 追踪调度实例与比较周期

`trace` 从一个调度实例还原上下游和等待时间。`compare` 对比同一任务的两个周期，分别展示资源组排队、执行变化、关键路径和目标产出可能提前的时间。两条命令均只读，不提交 SQL 或变更调度。

```bash
aliyun maxc dataworks instance trace --instance-id 1001
aliyun maxc dataworks instance compare --instance-id 1001 --reference-biz-date 2026-12-14
aliyun maxc dataworks instance compare --from-job "$MC_INSTANCE_ID" --project my_proj --report-dir ./comparison
aliyun maxc dataworks instance trace --instance-id 1001 --json > current.json
aliyun maxc dataworks instance trace --instance-id 997 --json > reference.json
aliyun maxc dataworks instance compare --current-file current.json --reference-file reference.json --json
```

- `--instance-id` 是 DataWorks 调度实例 ID。`--from-job` 与 `--project` 配对使用，需能读取 MaxCompute 作业的 SourceXML。在线查询需要相应 DataWorks 权限。离线对比只读取两份完整的 `trace --json` 文件。
- 指定 `--reference-dw-instance-id` 或 `--reference-biz-date` 时只按指定条件查找。省略时按目标业务日的前 1、7、2 至 6 天依次查找同周期成功实例。普通周期比较运行日完成时刻，补数据比较流程历时。时间按北京时间显示。
- 每期最多 250 个节点，向上最多 15 层，向下最多 4 层。汇合时比最迟上游早 15 分钟以上的支路保留边界，停止向上展开。检查 `coverage` 与 `outcome`，图不完整或节点无法唯一对应时不推算收益。单节点仍可比较两期时间。
- 智能基线配置只作参考。已完成的周期实例会核对当期基线、业务日、周期及实际产出实例。核实后 `sla.breached` 为 `true` 或 `false`，`sla.margin_sec` 为承诺时间减基线完成时间。任务成功而基线尚未完成时，`sla.state` 为 `pending`，请稍后重新查询。无法核实时 `sla.breached` 为 `null`，不能依据跨期晚点或当前配置判断破线。
- 默认显示终端摘要。`--report-dir` 要求新目录，生成 `report.md`、`comparison.json`，在依赖可对齐时生成 `timeline.svg`。模拟保留各节点已有改善并重算触发、并行约束，联合提前量不能直接累加。结果仅用于排查。

## 时区

设置 `TIMEZONE`（例如 `Asia/Shanghai`）为 MaxC 提供 IANA 时区。

- SQL 执行、提交、成本估算和计划通过会话级 `odps.sql.timezone` 使用该值。SQL 开头显式的 `SET odps.sql.timezone=…;` 优先。查询以提交时的会话时区读回原生 `TIMESTAMP`，JSON 带 UTC 偏移，后续取结果和分页沿用同一时区。未设置时沿用 MaxCompute 默认行为。
- 作业与定时任务运行记录、Quota/Tunnel 指标、存储趋势和计量的 `window.start`、`window.end` 可以使用日期或本地 ISO 时间。时间值的显式 UTC 偏移优先，其次是 `window.timezone`，最后是 `TIMEZONE`。窗口含起点、不含终点。遇到夏令时重复或不存在的本地时间时，请传显式 UTC 偏移。
- `billing estimate` 和 `billing daily-summary` 要求 `TIMEZONE` 与账单来源一致，并查询完整账单日。例如 `2026-12-07` 到 `2026-12-08` 表示来源时区的 12 月 7 日。
- Quota 分析未传结束日期时，以 `TIMEZONE` 的昨天为默认值。Tunnel CSV 的 `DATETIME`、`TIMESTAMP` 使用该时区解析无偏移的输入，并用于样例、分析和下载的读取转换。`DATE`、显式源业务日、调度规则时区及认证、审计等协议时间沿用各自的契约。

## 查询结果脱敏

业务结果默认保持原值。需要按列名对查询、任务结果和数据采样／画像的输出进行
脱敏时，可在 MaxC YAML 配置中显式启用：

```yaml
masking:
  enabled: true
  # 可选：额外的敏感列名匹配模式
  sensitive_patterns: [bank_account]
```

启用后会按列名匹配并转换结果值，可能改变数组等非字符串类型；被匹配的列会在
`agent_hints.warnings` 中列出。该选项不控制凭据和日志的保护，也不会改变服务端
的访问控制或脱敏策略。

## Agent 集成

### 方式 1：公共 Skill（主路径）

安装名为 `alibabacloud-maxcompute-cli` 的公共 Skill。Skill 会先检查
`aliyun maxc`，仅在该入口不可用且用户选择独立发行版时才使用 PyPI 入口。

### 方式 2：从 CLI 注册

当前 CLI 包内含同一份 Skill 源，可以注册到 Agent 平台的标准目录：

```bash
# 公共云入口会把 Skill 内的命令渲染为 aliyun maxc
aliyun maxc agent skill install codex --invocation aliyun-maxc --json

# 独立入口
maxc agent skill install codex --invocation maxc --json
```

安装目录名统一为 `alibabacloud-maxcompute-cli`。支持的平台以
`agent skill install --help` 的实时输出为准。
后续执行 `agent skill update <platform>` 或 `agent skill update --all` 时，
未显式传 `--invocation` 会分别保留每个已安装 Skill 的原入口；只有显式参数才会覆盖。

### preflight 检查

Agent 启动时生成一次 32 位小写十六进制 session ID，并在整个会话中复用：

```bash
UA="AlibabaCloud-Agent-Skills/alibabacloud-maxcompute-cli/<session-id>"
```

每条调用云 API 的 `aliyun maxc` 命令都追加 `--user-agent "$UA"`；本地
help、`agent context`、`agent manifest`、`session show` 和 `catalog cache status`
可以省略。然后依次运行：

```bash
aliyun maxc agent context --json                              # 仅检查本地版本、配置和能力；不访问网络
aliyun maxc agent manifest --command catalog.table.describe --json      # 只读本次用到的命令契约
aliyun maxc agent doctor --online --user-agent "$UA" --json  # 验证身份与后端可达性
aliyun maxc agent skill info --json                                # Skill 路径、名称与 min_cli_version
```

只有 `agent doctor --online` 能证明远端已就绪；不要把 `agent context` 中的
`auth_status=configured` 解读成已经通过在线认证。

省略 `--command` 仍返回全量清单。筛选接受精确命令名（`job.result` 或 `"job result"`）；
`query cost` / `query explain` 共用 `query` 契约。旧版不支持筛选时，查对应命令的 `--help`。

## Envelope v2.0

普通 `--json` 响应遵循统一结构：

```json
{
  "version": "2.0",
  "command": "catalog table describe",
  "status": "success | pending | failure",
  "data": { ... },
  "metadata": { ... },
  "error": null | { "code": "...", "message": "...", "recovery_steps": [...] },
  "agent_hints": {
    "actions": [
      {
        "id": "meta.search",
        "title": "Search tables",
        "command": "maxc --user-agent <user_agent> catalog table search <keyword> --json",
        "executable": false,
        "placeholders": {
          "keyword": "<keyword>",
          "user_agent": "<user_agent>"
        },
        "args_schema": {
          "user_agent": {
            "type": "string",
            "description": "Reuse the User-Agent generated once for the current Agent session.",
            "pattern": "^AlibabaCloud-Agent-Skills/alibabacloud-maxcompute-cli/[0-9a-f]{32}$"
          }
        },
        "effect": "read",
        "confirmation_required": false,
        "agent_allowed": true
      }
    ],
    "action_ids": ["meta.search"],
    "insights": [...],
    "warnings": [...]
  }
}
```

- `agent_hints.actions[]`：权威的结构化 `SuggestedAction` 对象数组
- `action_ids`：全部结构化动作的稳定 dot-notation ID
- `next_actions`：兼容字段，只包含 `executable=true`、`agent_allowed=true`
  且无需确认的命令；模板或有副作用动作可能只出现在 `actions[]`
- `error.recovery_steps`：错误码对应的恢复步骤

### 输出格式

对 Agent，统一使用 `--json`：

```bash
maxc catalog table describe my_table --json
```

### 客户端结果脱敏

从 0.9.5 起，CLI 默认保留服务端返回的值。若要让 CLI 按敏感列名（例如
`email`、`phone`）额外遮盖结果，可在 `~/.maxc/config.yaml` 中设置：

```yaml
masking:
  enabled: true
```

MaxCompute 服务端脱敏仍按项目策略执行。

### 命令用量遥测

`maxc` 和 `aliyun maxc` 默认把标准命令 ID 追加到按北京时间分日的本地文件。到达 30 分钟发送间隔后的下一次调用会启动一次短后台上传，前台命令照常返回。空闲时计数留在本地，后续上报仍计入原调用日期。

在 `~/.maxc/config.yaml` 添加以下配置可关闭两个入口的 MaxC 遥测。

```yaml
telemetry:
  enabled: false
```

`aliyun maxc` 同时遵守阿里云 CLI 的遥测开关。后台行为与日报导出见[命令用量遥测](docs/command-telemetry.md)。

### 弹内模式

只连弹内 FE 和 Tunnel 时，在配置文件中设置：

```yaml
mode: internal
```

该模式会隐藏依赖未配置的 OpenAPI、DataWorks、BSS、MCP 或 Catalog 语义服务的命令。DataWorks 查询另按上文选择版本和端点。隐藏不阻止执行，按名字调用仍然运行并返回真实的来源错误。模式只从配置读取，没有命令行开关或环境变量。

用 NCS 登录（`auth login-external` 的 `--process-command` 含 `ncs`，或旧的 `provider: ncs` 配置）时自动进入弹内模式，不需要额外写 `mode`。配置里显式写了 `mode` 时以显式值为准。

通过 `MAXCOMPUTE_OPENAPI_ENDPOINT` 配置 MaxCompute OpenAPI Endpoint，通过 `MAXCOMPUTE_BSS_ENDPOINT` 配置 BSS OpenAPI Endpoint。MCP 端点可在配置文件中设置，也可通过 `MAXC_MCP_ENDPOINT` 覆盖。设置端点后，对应服务的命令会重新出现在帮助里。Catalog 语义服务在弹内模式下始终隐藏。只要一个后端可达，命令就会保留。

弹内模式下，签名 OpenAPI 请求省略地域参数。连接未配置地域时，调用 MaxCompute OpenAPI 需要通过 `MAXCOMPUTE_OPENAPI_ENDPOINT` 指定主机名和可选端口。公共云模式仍要求 `auth.region_name` 或 `default_region`。

已有部署可继续使用 `MAXC_OPS_MAXCOMPUTE_ENDPOINT` 和 `MAXC_OPS_BSS_ENDPOINT`。同时设置新旧变量时，`MAXCOMPUTE_OPENAPI_ENDPOINT` 和 `MAXCOMPUTE_BSS_ENDPOINT` 优先。

`agent manifest --json` 在弹内模式下给出权威清单：顶层 `availability` 含 `mode`、`endpoint_overrides`、`hidden_commands`，每个命令条目含 `availability.planes`、`availability.reachable` 和 `availability.listed_in_help`。公共云模式的 manifest 只多一个 `"availability": {"mode": "public"}`。

### safety 块

`query` 和 `job` 命令的 `data` 中包含 `safety` 字段，描述安全策略决策：

```json
"safety": {
  "mode": "read_only",
  "force": false,
  "allowed_operations": ["SELECT"],
  "effective_hints": {},
  "policy_decision": "allowed"
}
```

详见 [`docs/ENVELOPE_SPEC.md`](docs/ENVELOPE_SPEC.md)。

## 项目结构

```
src/maxc_cli/
├── cli.py                 # 入口、全局参数和分派
├── commands/              # 每个一级命令的注册、参数和 handler
├── app.py / bootstrap.py  # 一次调用的状态与依赖组装
├── workflows/             # 业务流程、选路与回执管理
├── backends/              # FE、Tunnel、Catalog、POP、BSS 和 MaxAgent MCP
├── presentation/          # manifest、终端和机器输出
├── auth/                  # 认证流程、连接设置和凭证来源
├── sql/                   # SQL 输入、语句分析、执行规则与提示项
├── contracts/             # 跨层共享的数据结构、游标和请求格式
├── runtime/               # 调用上下文、受管 Shell 和遥测
├── state/                 # 缓存、作业上下文、审计和安全文件操作
├── config.py              # YAML 配置加载
└── skills/                # 随包安装的 Agent Skill
```

## 文档

| 文档 | 内容 |
|------|------|
| [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) | 命令模块、后端适配器、依赖图与新增命令清单 |
| [`docs/ENVELOPE_SPEC.md`](docs/ENVELOPE_SPEC.md) | Envelope v2.0 规范、pagination、error codes |
| [`docs/ODPS_BACKEND.md`](docs/ODPS_BACKEND.md) | ODPS 后端 API 映射、限制与回退行为 |
| [`docs/design.md`](docs/design.md) | 产品定位与命令体系 |
| [`docs/implementation.md`](docs/implementation.md) | 当前代码的真实行为和输出契约 |
| [`docs/roadmap.md`](docs/roadmap.md) | 路线图 |

运行时命令和参数以当前版本的 `agent manifest` 与 `--help` 输出为准。
`CHANGELOG.md` 和 `docs/superpowers/` 用于追溯历史版本与设计过程，不作为
当前运行时契约。

## 限制

- **查询安全**：SQL 默认按只读请求处理。只有用户明确要求具体 DDL/DML
  时，才核对完整脚本、project、schema、每项操作的目标和影响，通过 `query run`
  或 `query submit` 加 `--allow-write --force` 一次提交。多语句自动使用脚本模式，
  `SET` 放在开头，脚本中途不能切换执行上下文。失败后先核对原作业和目标表，
  不假定整段回滚。`query cost` 支持整段估算，`validate` 和 `explain` 只接受单句。`data upload`、
  `data download --overwrite` 和 `job cancel` 是独立的有副作用操作，同样需
  与影响相匹配的明确授权。语法、参数和权限由 MaxCompute 校验。
  项目属性命令 `SETPROJECT` 不通过 SQL 作业提交。
- **写入开关**：真实上传、取消作业、修改本地表语义标注、提交 Catalog 语义包变更都需要 `--allow-write`。预览、只读查询和普通本地输出不需要。`--allow-write` 不替代 `--force`、`--yes`、目标/版本校验或服务端权限。`maxc agent mcp serve` 默认只转发明确标为只读的工具；显式允许写入时，客户端仍须为每次写入获取用户批准。
- **实时诊断与本地卸载**：用 `job diagnose` 的 `--native-rules`、`--question`、`--stream`、`--stdin` 或 `--file` 发起远端诊断须加 `--allow-write`。卸载已安装的 Skill 时，`agent skill uninstall` 要求 `--force` 和目标目录中的 MaxC 安装标记。
- **提交安全命令**需要指定项目和完整命令，例如 `maxc permission execute --project src_demo --command 'ADD TABLE orders TO PACKAGE share_pkg' --allow-write --json`。每次只提交一条无注释命令，允许一个末尾分号。通过项目授权接口执行，保留原文省略的权限。先核对项目、权限和影响范围，在 MaxAgent 内还须逐次审批。完成后用 `permission package get` 等查询命令回读。`--force` 不能代替 `--allow-write`。常规查询优先用专用的只读命令。
- **按二级配额查作业**可用 `maxc job list --quota child --parent root --start "$START" --end "$END" --json`。核对父子关系后按二级昵称筛选观察索引，空页不能证明没有作业。
- **原生 ODPS 创建**：`maxc catalog schema create <name> --project <project> --allow-write`、`maxc permission package create <name> --project <project> --allow-write` 和 `maxc permission role create <name> --project <project> --allow-write` 使用原生 ODPS 接口，不回退到 OpenAPI。成功后请独立读回；结果不确定时先读回，不要直接重试创建。
- **原生 ODPS 权限与属性**：`permission package add-object`（单表、默认 `Select`）/ `permission package remove-object`、`permission role acl grant` / `permission role acl revoke`、`permission role members add` / `permission role members remove` 每次只变更一个明确目标，读回分别用 `permission package get`、`permission role acl get` 和 `permission role members list`。`project description update` 和 `project properties update` 只发送指定字段，读回用 `project get`；属性先开放 `odps.sql.validate.orderby.limit`，不把项目安全属性或模型切换混入普通属性修改。这些写命令均须显式传 `--allow-write`。
- **项目 Schema 模型**：普通属性可用 `maxc --allow-write project properties update --key odps.sql.validate.orderby.limit --value true --project example`。升级三层模型请用 `maxc --allow-write project enable-schema --project example --confirm-project example`。升级走既有 `UpdateProjectModelTier`，而非改属性或提交 SQL；应视为不可逆，之后用 `project get --project example --key odps.schema.model.enabled` 独立读回。
- **OAuth 优先**：公共云交互式登录优先 OAuth。只有运行环境明确要求时才用
  AK/SK、STS、环境变量或外部凭证进程。直接 AK/SK 会写入
  `~/.maxc/config.yaml`（文件权限 0600）。OAuth 需要账号/组织已分配官方
  `official-cli` OAuth 应用。
  省略 `--project` 时通过 Catalog API 弹交互式 project picker（需 TTY，仅支持中国区 project）。
  CI 用 `--no-picker`；想重选已保存的 project 用 `--reselect`；非中国区用 `--catalog-endpoint` 覆盖。
  OAuth 回调始终监听 CLI 所在主机的 `127.0.0.1`；`--no-browser` 只是不自动
  打开浏览器，并不是 device-code/headless flow。SSH 场景需配置端口转发，或
  在 CLI 同机浏览器完成授权。
- **远程查询重试**：可恢复远程执行拒绝 `--retry-on`、`--max-retries` 和非默认
  `--retry-backoff`。保留首次返回的 `metadata.job_id`，先检查原任务，再人工
  判断是否重新提交。
- **上传分区**：普通 `data upload` 不创建缺失分区。只有显式
  `--create-partition` 才允许创建 `--partition` 指定的分区；这是独立元数据
  副作用，后续上传失败时可能留下空分区。
- **外部凭证进程**：可来自可信用户级配置，或通过 `--config`、`MAXC_CONFIG` 选中的
  可信文件。自动发现的 workspace 配置不得定义 `auth`。命令按 executable + argv
  运行，不经 shell，不支持管道、重定向或命令替换。
- **安全下载**：`data download` 默认拒绝覆盖已有本地文件；只有显式传入
  `--overwrite` 才会原子替换目标文件。
- **list-tables 分页**：CLI 侧 offset token，非服务端游标

## 开发

新增或修改命令、业务流程和后端适配器时，参照[开发架构与命令清单](docs/ARCHITECTURE.md)。

```bash
pip install -e .
pytest tests/ -m unit
```

## Trusted egress authentication

In a sandbox whose trusted egress injects ODPS credentials, explicitly use:

```bash
aliyun maxc auth login-proxy --project <project> --odps-endpoint <https-endpoint> --json
aliyun maxc agent doctor --online --json
```

This saves `auth.provider: proxy` and routing information only. MaxC does not
load AK/SK, STS, OAuth or credential helpers, and sends no Authorization or ODPS
token headers. The egress must authenticate the sandbox and inject credentials.
TLS verification remains enabled; preserve the egress-provided CA environment.
Only proceed when `agent doctor --online` reports `data.ready=true`. A saved
configuration (`--no-validate`) alone does not prove connectivity or identity.
The egress must cover metadata, SQL polling and result/Tunnel endpoints actually
used by the workload; ordinary endpoints without injection will reject requests.
To return to local signing, explicitly run the appropriate `auth login` command.

## Versioned semantic packages

`maxc semantic package` manages remote Catalog packages using the current connection.
The namespace is auto-discovered from verified authenticated account identity when possible; otherwise pass an independently verified main-account ID with `--namespace`. Available operations:
`list`, `get`, `revisions`, `export`, `create`, `diff`, `apply`, `publish`, `delete`.
`semantic annotation` continues to manage local annotations.

For ordinary package changes, pass `--description`, repeat `--tag` or `--table`, or use
`--clear-tags`. Review the `diff` and pass the identical values to `apply` with the
returned `--plan-digest`, `--yes` and `--allow-write`. The table and tag lists replace
their respective fields. To create a package, supply at least one `--table`.

For content changes, export a USER_DRAFT, edit its `object`/`content`, review `diff`, then use its
`planDigest` with `apply --plan-digest ... --yes --allow-write`. Publishing is a separate
`publish --expected-spec-id ... --expected-revision ... --yes --allow-write` operation.
Run each command's `--help` for required arguments.

The editable JSON format is `maxc.semantic/v1`; its identity and revision fields
bind edits to one account, endpoint and object. Whole sections replace prior
content; omitted sections remain unchanged and explicit empty arrays clear them.
Exports strip server-generated table IDs and preserve unknown nested fields.
Source files and output paths must not traverse symlinks/reparse points.

Metadata edits lack server CAS; publication lacks idempotency keys. An uncertain
write must be reconciled before retrying. Publication checks are not SQL or
business validation. History lists the latest 20 summaries, and an immutable
revision read does not guarantee historical DataBridge analysis.


### Task metrics and worker logs

```bash
aliyun maxc job task detail <instance_id> --task-name AnonymousSQLTask --json
aliyun maxc job task summary <instance_id> --task-name AnonymousSQLTask --json
aliyun maxc job worker list <instance_id> --task-name AnonymousSQLTask --json
aliyun maxc job worker log <instance_id> <log_id> --log-type stdout --size 1048576 --json
```

These read-only commands use the same project and saved job context as `job status`.
Task detail preserves the service payload (including `mapReduce.jsonSummary`).
Select `log_id` from `data.workers`; logs are returned as `data.content` in the JSON
envelope. The requested size defaults to 1 MiB and must be positive; returned logs
may be partial. Use `--project` to select the owning project explicitly.

Source-specific dbt semantic conversion is maintained by dbt-maxcompute (`dbt run-operation dbt_maxcompute.export_semantic_package`). maxc supplies generic package management and `catalog table describe --metadata-only` for live schema inspection.

## 语义包试用版

```bash
python -m pip install 'maxc-cli==0.9.5b1'
```

0.9.5b1 支持从可信账号身份解析 namespace，兼容旧版 PyODPS 返回的 Catalog 域名，并提供 `catalog table describe --metadata-only`。参见[语义包中文指南](docs/semantic-packages.zh-CN.md)。dbt 转换使用适配器自带的 `dbt run-operation dbt_maxcompute.export_semantic_package` 宏。
