# MaxC CLI 开发架构

本文定义新增命令、业务流程和后端适配器的代码归属。运行中的命令和参数以对应版本的 `agent manifest`、`--help` 为准。[产品设计](design.md) · [Envelope v2](ENVELOPE_SPEC.md) · [制品功能测试](release-e2e.md)

## 模块与依赖方向

```mermaid
flowchart TB
    Entry["aliyun maxc / maxc"] --> CLI["cli.py · 入口、写入许可与分派"]
    CLI --> Commands["commands/ · 每个一级命令独立注册"]
    CLI -.-> Bootstrap["bootstrap.py · 按调用组装依赖"]
    Commands --> Presentation["presentation/ · 帮助、manifest 与输出"]
    Commands --> Workflows["workflows/ · 业务流程与选路"]
    Bootstrap -. "注入连接与状态" .-> Workflows
    Workflows --> FE["FE"]
    Workflows --> Tunnel["Tunnel"]
    Workflows --> Catalog["Catalog"]
    Workflows --> POP["MaxCompute POP"]
    Workflows --> BSS["BSS"]
    Workflows --> MCP["MaxAgent MCP"]
    Workflows --> SQL["sql/ · 语句分析与执行规则"]
    Workflows --> Local["state/ · 缓存、回执、审计和文件操作"]
    Bootstrap --> Auth["auth/ · 认证与连接设置"]
```

实线表示调用或契约生成，虚线表示依赖组装。`app.py` 将业务操作绑定到一次调用的配置、连接和本地状态，`bootstrap.py` 组装各后端。

| 位置 | 负责 | 开发约定 |
| --- | --- | --- |
| `cli.py` / `bootstrap.py` | 进程入口、全局参数、命令分派、通用写入许可、错误出口和依赖组装 | 根据命令分支按需构造连接。`--help`、`agent manifest` 和 `agent context` 可以在无凭证、无远端连接时完成。 |
| `commands/<一级命令>.py` 或 `commands/<一级命令>/` | 命令分组、参数、别名、handler、认证要求、副作用和输出约定 | parser、manifest 和运行时许可使用同一份命令定义。父节点先于叶子注册，读写入口独立登记。 |
| `workflows/<业务能力>` | 操作校验、后端选择、流程编排、分页、续查、回执与重试 | 使用具名的业务操作，显式传递项目、Schema、地域、来源或必要的回执。`query` 和 `query submit` 可共享提交与 SQL 安全策略。 |
| `backends/<协议>` | SDK 或 HTTP、签名、endpoint、请求和响应转换 | FE、Tunnel、Catalog、MaxCompute POP、BSS、MaxAgent MCP 分别维护。可复用签名传输。适配器的依赖限于客户端、协议工具和请求/结果类型。 |
| `presentation/` | manifest、Envelope v2、终端格式、CSV/NDJSON、Job 流与文件输出 | 业务返回结果或错误与来源，由呈现模块序列化。保留各命令的退出码、stdout/stderr 和原子文件行为。 |
| `auth/` 与 `config.py` | 认证流程、连接设置、配置加载 | 复用凭证来源优先级和现有请求作用域。 |
| `sql/` | SQL 输入、语句分析、执行规则和提示项 | `query`、`query submit` 和 FE 适配器共享同一套 SQL 规则。 |
| `contracts/` | 分区、游标、协议值和请求结构 | 生产者和消费者直接使用具名模块，共用与协议无关的数据规则。 |
| `state/` | 缓存、作业上下文、审计、文件权限和原子发布 | 沿用状态锁、路径校验与权限约定。 |
| `runtime/` | CLI 调用上下文、受管 Shell 和遥测 | 进程级逻辑以可脱离业务执行的模块维护。 |

`src/maxc_cli/` 顶层放入口、依赖组装、共享模型、异常类型和配置加载。通用实现以调用方共享的职责命名，例如语句判定放在 `sql/statements.py`，游标在 `contracts/pagination.py`，PyODPS 错误转换在 `backends/fe/errors.py`，传输文件安全和 CSV 编解码分别在 `state/files.py` 与 `backends/tunnel/csv_codec.py`。

在 `commands/` 中按一级命令定位 `agent`、`auth`、`billing`、`data`、`job`、`knowledge`、`mcp`、`meta`、`query`、`quota`、`schedule`、`semantic`、`session`、`storage`。有多个独立职责时使用包，小命令组使用单个文件。每个一级命令由组合入口显式登记。

## 新增或修改命令

1. **确定命令契约。** 在一级命令模块内登记路径、参数、别名和 handler。定义每个可观察分支的认证、联网要求、输出和副作用。对 `--dry-run` 等条件分支，manifest 与运行时从同一份条件取值。保持 argparse 的 `allow_abbrev=False`。在注册处通过 `maxc_contract` 绑定 `CommandContract`；`job diagnose` 展示了同一命令的副作用与运行许可怎样登记。
2. **补功能测试。** 通过真实 CLI 子进程检查帮助、manifest、退出码、stdout/stderr 和结果。用现有回环夹具观察请求和回执。涉及写入时，至少覆盖缺少许可时零写请求、获准写入的目标与来源、可用时的读回；诊断、作业等可恢复流程覆盖沿原 ID 续查。先让新行为用例失败，再写足以通过的实现。纯重构先固定并通过基线行为测试。
3. **实现业务流程与协议调用。** 命令层把参数转换为业务请求。业务层负责作用域、选路、精确确认和重试语义。适配器解析协议，返回结果、错误、来源和请求 ID。远端变更发出后，继续沿原 ID 或目标读回。
4. **同步可发现性。** 更新适用的命令示例、随包 Skill 和契约测试。确认真实 `--help`、manifest 与实际行为一致。对已有命令，核对原有参数、错误码和机器输出合同；有意改变用户行为时在变更说明中逐项列出。
5. **跑候选验收。** 执行开发指引的源码检查，用独立安装的 wheel 或冻结二进制运行全命令 FT。对认证、选路和真实协议行为补目标环境回归，并记录证据。[开发指引](../CLAUDE.md) · [制品功能测试](release-e2e.md)

### 用例归属

| 命令 | 业务决策 | 可以观察的结果 |
| --- | --- | --- |
| `quota plan effective` | 根据已解析的地域和配额标识读取生效计划 | 独立读入口与原有 POP Action。 |
| `job diagnose` | 区分触发和续查，沿原项目、实例与诊断 ID 恢复 | 触发一次，已取得 ID 后只发续查请求。 |
| `project properties update` | 根据请求字段和权限决定 FE 或 POP 路径 | 同一请求作用域，许可拒绝时零写入，获准时有来源回执。 |
| `data download` | 选择表、分区和文件覆盖策略 | Tunnel 数据、输出内容、失败时的文件状态。 |

## 配置、输出与验证

- 认证沿用配置解析和身份提供器。显式选择的配置可以携带认证设置。自动发现的工作区配置只负责项目行为。OAuth 使用 Authorization Code + PKCE 和回环回调，`--no-browser` 控制自动开浏览器。凭证进程按 argv 执行。`agent doctor --online` 提供在线就绪证据。
- 缓存和作业上下文分别由 `LocalCache`、`JobStore` 管理。保留延迟创建、锁、文件权限和原子更新。诊断与 SQL 续查复用原项目、地域和回执。
- 普通 JSON 响应遵循 Envelope v2。CSV/NDJSON 记录输出和 Job 流使用各自的格式。Agent 优先使用结构化 `agent_hints.actions`。随包 Skill 位于 `src/maxc_cli/skills/`。
- 源码最低支持 Python 3.9。回环 FT 使用隔离配置、合成凭证、MaxCompute Emulator 和协议夹具。实服证据单独记录环境、命令、请求 ID 与读回结果。制品的构建、测试和发布分别验收。[用户运行指引](../AGENTS.md) · [开发指引](../CLAUDE.md) · [版本发布验收](release-e2e.md)

## MCP Tool 参数发现

`knowledge ask`、`knowledge search`、`job diagnose` 的 Gateway 路径通过
`tools/list` 读取三个固定 Tool 的 `inputSchema`。新增参数由 `commands/mcp_inputs.py`
生成，`agent manifest` 的 `mcp_input_schema` 保留必填条件和嵌套约束。只有
`tools/call` 执行具体业务。FE 快照、原生规则诊断和诊断续查保持原有路由。

- 位置参数依次映射到 `question`、`query`、`instance_id`。保留 `--context-lines`、
  `--constraint`、`--reference-job PROJECT JOB_ID` 和 `--related-job PROJECT JOB_ID`。
- 下划线参数名映射到连字符。布尔值使用正反选项，数组、对象通过 JSON 提供。
  服务端默认值用于展示。除原有地域、搜索条数等兼容行为外，不自动补发默认值。
- `--model-mode enhanced` 可能消耗 MaxAgent Credits，需明确提供 `--allow-write`。
  新增涉及费用、权限或副作用的参数仍需单独评审。
- 执行时首次发现、缓存超过一小时或遇到未知选项会刷新。相关命令帮助和全量或对应命令的 Manifest 在有可用凭证且缓存缺失或过期时尝试刷新，最多等待 2 秒。失败时回退到已有缓存或
  `contracts/mcp_inputs.py` 内置快照。快照按 Gateway aec4f35c 源码整理，保留部分旧版
  CLI 校验。若无法识别访问身份，不跨进程复用缓存。
- 本版接受对象根节点、简单字段名、无环本地定义引用。远程引用、正则约束、
  与 CLI 控制选项重名或不兼容的 Schema 回退到可用缓存或快照。上线前需核对
  目标地域的实际 Schema 和默认行为，并验证该地域的认证和计费提示。
