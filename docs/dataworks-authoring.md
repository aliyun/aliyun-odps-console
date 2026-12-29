# DataWorks 周期节点、离线同步与发布

公共云使用 `maxc dataworks`。MaxC 直接签名请求 DataWorks OpenAPI，不启动其他 CLI。使用新版数据开发的单个周期节点。离线同步使用 [DI 节点](https://help.aliyun.com/zh/dataworks/user-guide/dataworks-nodes)，创建后获得 IDE 节点 ID。此流程不操作整库迁移、实时 DIJob 或旧版文件发布。

| 操作 | 公共云 2024-05-18 |
|---|---|
| 开发态回读 | GetNode |
| 新建或保存 | CreateNode、UpdateNode |
| 提交上线 | CreatePipelineRun，Normal |
| 查看发布单 | GetPipelineRun |
| 推进指定阶段 | ExecPipelineRunStage |
| 核验生产任务 | GetTask，ProjectEnv=Prod |

先核对当前身份、区域、空间和对应 Action 授权。确认使用公共云模式 public 和对应地域。

## 创建日同步节点

复制[暂停状态的 ODPS 到 MySQL 示例](examples/odps-to-mysql.json)。替换属主、目录、上下游产出、资源组、数据源、表和列。核实调度参数能将 `${bizdate}` 展开成源分区日期。示例使用 insert，重跑可能重复写入，先在隔离表核对唯一键与重复执行策略。启用周期执行需要明确选择 Normal 并发布。Pause 即使发布成功也不会正常按期运行。

[CreateNode](https://help.aliyun.com/zh/dataworks/developer-reference/api-dataworks-public-2024-05-18-createnode) 接受 FlowSpec。把[同步脚本](https://help.aliyun.com/zh/dataworks/user-guide/configure-a-batch-synchronization-node-by-using-the-code-editor)作为 JSON 字符串放在 script.content。示例采用一对 reader、writer 和已有的数据源。请保留真实空间所需的资源和参数。禁止在文件中写入密钥。示例未在真实数据源执行。

需要当天运行时，先确认空间支持[发布后即时生成](https://help.aliyun.com/zh/dataworks/user-guide/configure-immediate-instance-generation-for-a-node)。instanceMode 设为 Immediately，定时时间至少预留 10 分钟并留足发布耗时。默认 T+1 次日才生成。核对有效期和实际生成的实例，避免把等待时间误报为失败。仅验证调度时可使用 stream 测试插件和少量合成记录，结果不代表外部数据源的连接或落库成功。

```bash
maxc dataworks sync plan --workspace-id "$WS" --spec-file sync.json --json
```

检查文件全文和 proposed，记录 plan_id。计划只检查结构和输入，不能证明连接、权限或调度可用。确认创建后才执行下一条。

```bash
maxc dataworks sync create --workspace-id "$WS" --spec-file sync.json --plan-id "$PLAN" --force --allow-write --json
```

## 配置周期调度

普通周期节点使用 node plan 和 node save。更新时同时给两条命令传 --node-id，文件中的节点 id 必须相同。新建时省略两边的节点 ID。使用经过审阅的单节点定义，保留脚本、依赖、产出和运行资源。node get 只显示摘要，不能替代完整定义。更新前核对 current 中的脚本摘要，防止用过时定义覆盖新代码。计划生成后若凭据、目标、文件或服务端版本变化，重新审阅计划。版本检查与写入之间仍存在并发窗口。

```bash
maxc dataworks node plan --workspace-id "$WS" --node-id "$NODE" --spec-file node.json --json
maxc dataworks node save --workspace-id "$WS" --node-id "$NODE" --spec-file node.json --plan-id "$PLAN" --force --allow-write --json
maxc dataworks node get --workspace-id "$WS" --node-id "$NODE" --json
```

## 发布与核验

以下命令分步执行。保存回读 verified=true 后核对 revision 和发布影响。获得明确生产授权后提交。每次 resume 只推进从 status 查到的一个待执行阶段，审批留给平台。超时、限流或回执缺失时不要重发写请求。

```bash
maxc dataworks deployment submit --workspace-id "$WS" --node-id "$NODE" --revision "$REV" --ack-production --allow-write --json
maxc dataworks deployment status --workspace-id "$WS" --deployment-id "$DEPLOY" --json
maxc dataworks deployment resume --workspace-id "$WS" --deployment-id "$DEPLOY" --stage-code "$STAGE" --ack-production --allow-write --json
maxc dataworks deployment verify --workspace-id "$WS" --deployment-id "$DEPLOY" --json
```

保留原机状态目录内的发布回执。缺失时仍可查 status。顶层 success 表示命令完成。仅当 deployed 和 verified 同时为 true 时，生产节点的名称、负责人、脚本摘要、Cron 和启停设置通过回查。具体字段见 verified_fields。提供了实例生成模式和生效区间时也会比较这些字段。DI 脚本按 JSON 对象核验，忽略对象键顺序和排版，保留数组顺序和字段类型。其他脚本仍按原文核验。另行核对时区、依赖、资源组、首个自然实例与目标数据。回退需要另行审阅和发布旧版本，已写数据需单独处理。
