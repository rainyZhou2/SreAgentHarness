# SreAgentHarness 使用与运维参考

[项目首页](../README.zh-CN.md) · [English](reference.md)

[本地命令](#本地命令) · [部署](#部署) · [配置](#配置) · [API](#api) · [生产部署基线](#生产部署基线) · [生产控制平面](#生产控制平面) · [编排](#编排) · [Agent 运行时](#agent-运行时) · [记忆](#记忆) · [测试](#测试)

以下命令均在仓库根目录执行。未安装 `harness` 时，可用 `go run ./cmd/harness` 替代。

## 本地命令

运行时首次启动会创建数据目录和私有 token，并打印 API 调用方式。推理需要配置模型。可以运行 `harness local init`，设置 `ANTHROPIC_API_KEY` 或 `GEMINI_API_KEY`，或同时设置 `HARNESS_OPENAI_BASE_URL` 和 `HARNESS_OPENAI_MODEL`。可设置 `HARNESS_LOCAL_WEB=off` 关闭默认的 `web.fetch` 工具，或设置 `HARNESS_LOCAL_PROMETHEUS_URL` 加入只读的 `prom.query` 和 `prom.alerts`。使用 `-data DIR` 和 `-addr HOST:PORT` 可覆盖本地默认值。监听非回环地址需设置 `HARNESS_LOCAL_ALLOW_REMOTE=true`。

| 命令 | 作用 |
|---|---|
| `harness local init` | 选择模型提供方，用只读请求（不消耗 token）测试密钥，并保存到 `<data>/local.env`（权限 0600）。真实环境变量始终优先于该文件。 |
| `harness chat` | 终端内交互聊天，审批内联完成（`/approvals`、`/approve N`、`/resume`、`--yes`）；也可连接团队服务端（`-server`、`-token`）。 |
| `harness memory list \| set KEY VALUE \| rm KEY` | 查看和编辑智能体记住的个人偏好（桌面端在**记忆**页提供同样功能）。 |
| `harness memory review \| show ID \| approve ID \| reject ID [原因] \| archive ID` | 审核智能体提议记住的内容（CANDIDATE 与已机器验证的 VERIFIED 记忆）。人工 approve 只接受 VERIFIED，并通过固定版本审批端点发布为 APPROVED；普通 semantic 可召回 VERIFIED/APPROVED，procedural 必须 APPROVED。reject/archive 统一撤销，STALE 不能由 CLI 直接恢复发布。ID 可缩写为唯一前缀。 |
| `harness memory curate \| suggestions \| apply ID \| dismiss ID` | 查找值得搁置的记忆并审核建议（见“记忆整理”）。`apply` 把它们置为 STALE，恢复需要新证据和重新机器验证；`dismiss` 保留它们，同一发现不会再次提出。 |
| `harness compact-eval [-runs N]` | 用固定的排障历史衡量压缩器保留了什么：关键事实召回、模型看到的内容、引用保留、注入泄漏。未配置模型时只测确定性基线，并明确说明模型压缩器没有运行。 加 `-require-exact-evidence` 后每次原始响应都必须逐条完整匹配，缺调用、命中缓存、回退、拒收行和引用不匹配均失败。已测调用按 `raw_evidence.MatchedRows` 和 `ExpectedRows` 核对去重覆盖。 |
| `harness local doctor` | 检查数据目录、token、数据库完整性与版本、端口、磁盘占用、模型密钥和 Prometheus；有失败项时退出码为 1。 |
| `harness local backup [-out F]` | 为 `harness.db` 和存在的默认 `controlplane.db` 创建快照，并复制配置、事件归档和产物。令牌文件与 `local.env` 保留在本机。 |
| `harness local restore FILE` | 恢复备份；原数据目录保留为 `<dir>.before-restore-<时间>`，凭据保留在本机安装上。 |
| `harness local prune [-older-than 30d] [-yes]` | 删除过期的仅用于回放的产物（完整提示词、原始模型响应、清单）；运行结果、步骤、工具输出、记忆和事件日志保留。不加 `-yes` 只预览。 |
| `harness version` | 构建版本。 |

如果两次快照期间内核数据库发生变化，请暂停写入后重试。备份内容可能包含敏感数据，请妥善保管。通过 `HARNESS_CONTROLPLANE_DB` 指定的外部数据库需单独备份。恢复工具兼容没有控制平面的旧备份，此类备份不含 Work 和 Action 历史。备份和恢复都会检查两个数据库快照。清单声明的数据库缺失、文件数量或总大小与清单不符、现有凭据无法读取时，恢复会在替换目录前停止。

同一数据目录同一时间只能有一个 harness（加锁，第二个会被拒绝）。数据库记录结构版本：升级前会先复制为 `harness.db.v<N>.bak`，由更新版本写入的数据库会被拒绝而不是被改写。配置了真实模型时，长时间诊断会用模型生成的摘要压缩历史（`HARNESS_LOCAL_LLM_COMPACT=off` 可保持确定性摘要）：`obs:stepN` 引用会保留，工具输出作为数据传入，模型失败会回退到确定性摘要；被拒绝、失败和已执行动作的事实仍由内核自己追加。模型看到的是每段长输出的“显著摘录”（罕见行和故障词行，加上头尾），而不是前几百字节，所以埋在日志深处的关键行也能到达模型。

## 部署

本地使用 Compose 前，按[令牌文件示例](../deploy/tokens.example.json)创建 `deploy/tokens.json`。为各身份生成独立的随机令牌，将占位符替换为对应的 SHA-256 摘要。令牌原文保存在仓库外。Compose 自带的数据库凭据仅用于开发。

```bash
docker compose -f deploy/docker-compose.yml up --build
```

- 角色：`api` / `worker` / `scheduler`；单机可用 `all`，跨进程需要 NATS。
- Kubernetes 清单：`deploy/k8s/harness.yaml`。
- Kubernetes 预生产验收通过 `scripts/kubernetes-acceptance.sh --context CONTEXT --namespace NAMESPACE` 在指定集群验证条件写入、断点恢复、补偿及 Deployment 控制器收敛。预先准备独立命名空间，授予验收身份该命名空间中 `deployments.apps` 的 `get`、`create`、`patch`、`delete`。`HARNESS_KUBE_TEST_IMAGE` 与 `HARNESS_KUBE_TEST_ROLLBACK_IMAGE` 可指定允许的镜像，`--api-only` 用于只有 API Server 的隔离环境。
- 完整插件与配置示例：`deploy/harness.example.yaml`。
- 生产环境使用非 superuser 数据库角色，RLS 才会生效。

## 配置

| 变量 | 说明 |
|---|---|
| `HARNESS_DATABASE_URL` | PostgreSQL 服务端必填 |
| `HARNESS_NATS_URL` | 多进程唤醒、事件和流式分发。客户端每 5 秒探测一次，允许两次探测未应答。监测断连（`stale`）、重连和发件箱积压年龄。恢复依赖可达节点，持久写入还需 JetStream 多数派。 |
| `HARNESS_CONFIG` | 插件配置文件（YAML/JSON） |
| `HARNESS_AUTH_MODE` | `dev` / `token` / `oidc` |
| `HARNESS_OIDC_ISSUER` / `_AUDIENCE` | OIDC issuer 与 access token audience |
| `HARNESS_OIDC_CLIENT_ID` / `_SCOPES` | 桌面 SSO 的 public client 与 scope（空格或逗号分隔） |
| `HARNESS_SSE_MODE` | `push`（默认）/ `poll` |
| `HARNESS_MODEL_DAILY_BUDGET_USD` | 按租户和 UTC 日期限制模型费用，默认 `0` 关闭上限。 |
| `HARNESS_REQUIRE_DISTINCT_APPROVER` | 审批人不能是发起人 |
| `HARNESS_AUTO_PROFILE` / `_VERSION` | 自动会话的运行 Profile，默认 `sre-diagnosis` / `10` |
| `HARNESS_PLANNER_MODEL_ALIAS` / `_EFFORT` | Planner 使用的模型与 effort |
| `HARNESS_PLANNER_FALLBACK_PROFILE` / `_VERSION` | Planner 失败时回退的 flow Profile，默认不指定回退版本，使用 ReAct |
| `HARNESS_PLANNER_MAX_REPAIRS` / `_MAX_NODES` | 计划修复次数与计划节点上限 |
| `HARNESS_PLAN_APPROVAL` | `auto`（默认）/ `always` / `never`；`auto` 对含写操作的生成计划要求审批 |
| `HARNESS_PLAN_APPROVERS` | 计划审批人数；R3 计划至少 2 人 |
| `HARNESS_PLAN_MAX_REPLANS` | 生成的 flow 失败后在同一 Run 内重新规划的次数（默认 1，负数关闭）；新计划能看到已执行的节点和已完成的副作用，并作为新的 flow generation 执行 |
| `HARNESS_PLANNER_MAX_CHILDREN` / `_TOTAL_RUNS` / `_DEPTH` / `_ITERATIONS` | 生成图的并行、总 Run、嵌套与循环上限 |
| `HARNESS_PLANNER_MAX_MODEL_CALLS` / `_MAX_ESTIMATED_TOKENS` | 静态模型调用数与输出 Token 上限 |
| `HARNESS_OUTPUT_OFFLOAD_BYTES` | 超过该大小的工具结果落盘并摘要，模型通过 `harness.artifact_query` 按需查询（默认 24576，负数关闭） |
| `HARNESS_CONTEXT_PROVIDER_TIMEOUT` / `HARNESS_CONTEXT_MAX_FACTS` | 环境事实 provider 的单个超时与事实条数上限 |
| `HARNESS_PLANNER_REACT_PATTERNS` / `_FLOW_PATTERNS` | 规划失败时的路由正则，`\|\|` 分隔；`none` 关闭该列表 |
| `HARNESS_PLANNER_ROUTER_EXAMPLES` | `{"text","mode"}` 样例的 JSON 文件，替换内置路由分类器样例 |
| `HARNESS_PLANNER_FALLBACKS` | `{"name","services","goal_pattern","profile_id","version"}` 的 JSON 列表，优先于默认 runbook 匹配的 fallback 规则 |
| `HARNESS_PLANNER_MODEL_LADDER` | 逗号分隔的模型别名：第一个负责规划，每次修复升级到下一个 |
| `HARNESS_PLANNER_CACHE_TTL` / `_CACHE_SIZE` | 计划缓存时长（默认 `10m`，`0` 关闭）与条目数（默认 512） |
| `HARNESS_PLANNER_TYPICAL_OUTPUT_TOKENS` | Token 估算采用的单次输出量（默认上限的四分之一；负数按最坏情况） |
| `HARNESS_PLANNER_AUTO_PIN` / `_DRY_RUN` | 将未固定工具的 agent 节点固定到只读工具；审批前对计划做 dry run（默认都为 `true`） |
| `HARNESS_REASONING_VERIFY` | 对最终 task 结论做独立复核（默认 `true`；规则层无需模型） |
| `HARNESS_VERIFIER_MODEL_ALIAS` / `_EFFORT` / `_TIMEOUT` | 复核用的模型裁判（为空则只用规则）、effort 与超时（默认 `1m`） |
| `HARNESS_VERIFIER_MEMORY_IS_EVIDENCE` | 是否允许单独一条记忆支撑 VERIFIED 断言（默认 `false`） |
| `HARNESS_REASONING_MAX_BACKTRACKS` | 未被接受的结论退回 agent 的次数（默认 1，负数不退回） |
| `HARNESS_REASONING_SAMPLES` / `_MIN_AGREEMENT` | 最终结论的自一致性采样次数（默认 1：关闭）及所需一致率（默认 0.6） |
| `HARNESS_REASONING_CALIBRATION` / `HARNESS_CALIBRATION_MIN_FORECASTS` | 按 profile 做置信度校准（默认 `true`）及拟合所需样本数（默认 30） |
| `HARNESS_RUN_MAX_COST_USD` / `HARNESS_RUN_MAX_TOKENS` | 单个 Run 的模型花费上限（默认 0：关闭）；用到 80% 时提示 agent 收敛，用满时 kernel 不再调用模型、直接代为结论。profile 的 `run_limits` 只能收紧 |
| `HARNESS_LOOP_MAX_REPEATS` / `HARNESS_LOOP_STALL_STEPS` | 完全相同的调用（工具+参数）可重复执行的次数（默认 1，负数不限）；连续多少个工具结果没有新内容时提示停滞（默认 4，达到两倍时强制结论，负数关闭） |
| `HARNESS_MAX_PARALLEL_TOOLS` | 同一次模型响应中可并行执行的只读调用数（默认 4；1 表示每步一个调用） |
| `HARNESS_ARTIFACT_CACHE_BYTES` | worker 内存中缓存不可变 artifact、用于重建 agent 上下文（默认 64 MiB；负数关闭） |
| `HARNESS_TOOL_TOP_K` | 可见工具较多时，每个 Run 发送给模型的工具 schema 数（默认 30；负数全部发送）；其余只列名称，可用 `harness.load_tools` 加载 |
| `HARNESS_COMPACT_TOKENS` | 未压缩的工具结果超过约这么多 token 时压缩历史（默认 16000；负数只按步数） |
| `HARNESS_MODEL_ROUTINE_ALIAS` / `HARNESS_MODEL_ESCALATED_ALIAS` | 常规调查步使用的模型 alias，以及决定结果的步骤使用的 alias（默认沿用策略自身的 alias） |
| `HARNESS_SPECULATIVE_TOOLS` | 模型完整输出并记账后，提前执行允许的只读调用，工具步直接复用结果（默认 `false`） |
| `HARNESS_LEASE_SAFETY_MARGIN` | worker 在心跳间隔之外，再从租约中扣除的时钟漂移余量；按这个保守估计租约耗尽后即停止执行，也绝不派发副作用（默认 `2s`） |
| `HARNESS_COMMIT_RETRY_BUDGET` | 步骤提交失败后、在保持租约的同时重试的时长（默认 `30s`；负数只试一次）。结果不明的提交由带 Fence 的 attempt 行判定是否已落库 |
| `HARNESS_DB_LOCK_TIMEOUT` / `HARNESS_DB_STATEMENT_TIMEOUT` | 同时覆盖 PostgreSQL 内核和 Work 控制面事务的锁等待及语句超时。留空或填 `0` 时，内核默认 `2s` / `10s`，Work 默认 `5s` / `15s`。负时长沿用数据库设置，正时长范围为 1 到 2147483647 毫秒。 |
| `HARNESS_DB_TX_RETRIES` | 仅在可重试事务确定回滚或可安全重发时额外尝试 `1` 至 `8` 次。`-1` 关闭重试，`0` 使用默认值 3。提交结果不明时需要对账。 |
| `HARNESS_DB_IDLE_TX_TIMEOUT` | 写连接默认将 `idle_in_transaction_session_timeout` 设为 `1m`，`0` 沿用数据库设置。 |
| `HARNESS_MAX_RUNNING_PER_TENANT` | 连接同一个 PostgreSQL 主库的 Worker 共享每租户的有效 Run 租约上限。各 Worker 应配置相同正整数，默认 `0` 表示不限。 |
| `HARNESS_SHORT_TERM_MESSAGES` | 原样保留的历史对话消息数（默认 12；更早的消息压缩为摘要；负数全部保留） |
| `HARNESS_EMBEDDING_BASE_URL` / `_MODEL` / `_DIMENSIONS` / `_API_KEY_ENV` | 桌面运行时：使用 OpenAI 兼容的 embeddings 接口替代哈希 embedder；密钥从 `_API_KEY_ENV` 指定的变量读取（默认 `HARNESS_EMBEDDING_API_KEY`）。服务端在 `HARNESS_CONFIG` 中配置 `embedder: {name: http, …}` |

**模型费用上限**。共享 PostgreSQL 主库的 Worker 同时检查租户日预算和单个 Run 预算。SQLite 在单机上沿用相同规则。子 Run 分别计费。同一计费日或 Run 已登记的上限与新配置不一致时会拒绝准入。所有 Worker 应保持配置一致，排空在途 Run 后在 UTC 日界切换日上限。离线评估使用独立内存账本，固定到每个别名配置的首个端点。

设置正数金额上限时，端点需要有版本的输入、输出单价和明确的 token 上限。网关按输入和缓存的最高单价预留整个输入窗口，再加上输出上限对应的费用，向上取整到微美元。即使提示词很短，也可能因余额不足被拒绝。`self-hosted`、`unknown` 等缺价端点仅在关闭金额上限时可用，费用未知不能视为免费。

按 `tenant_id`、`next_check_at` 和 `reconcile_owner` 检查 `model_budget_hold` 中逾期的记录。只有明确未发送或供应商明确拒收且不计费，才允许自动切换端点。未决费用跨日保留。需从外部取得供应商账单并核对尝试身份，再用 `RecordModelOutcome` 提交 `RECONCILED` 修订。实际费用超过预留时，后续受限调用会被冻结。应保留账本并核查单价与 token 上限后再恢复。

生成计划会发出 `plan.generated`、`plan.validation_failed`、`plan.repaired`、`plan.fallback`、`plan.approval_requested`、`plan.approved`、`plan.rejected`、`plan.executed`、`plan.injection_suspected`、`plan.replan_requested`、`plan.replanned` 事件。Planner 指标在 `/metrics`：`harness_plan_total`、`harness_plan_duration_seconds`、`harness_plan_repairs_total`、`harness_plan_validation_failures_total`、`harness_plan_fallback_total`。

计划数据集会记录 plan artifact、分析结果、flow 状态、审批、结果、耗时与成本。`POST /api/eval/datasets/{id}/plan-cases` 录入已结束的 Run，`POST /api/eval/plan-runs` 离线回放冻结的数据集，并按变体（`react`、`fallback_flow`、`generated_flow`、`profile_flow`）汇总成功率、安全性、回放完成率、步数、耗时与成本。

其余配置见 `deploy/harness.example.yaml`。

## API

所有业务接口统一使用无代次的 `/api` 根路径，客户端只配置服务 Base URL；`GET /api/service` 返回整包 Release Version 与 Build Revision。`POST /api/runs`、`GET /api/runs/{id}/events/stream`（SSE）、`POST /api/runs/{id}/commands`（审批 / 暂停 / 取消）、`/api/sessions…`、`/api/memories…`、`/api/eval…`、`/api/evolution…`、`/api/extensions…`、`/api/triggers…`、`/api/reasoning…`、`GET /api/runs/{id}/attachments/{index}`、`/healthz`、`/metrics`。

`GET /api/works/{id}/view` 返回只读快照。事故的 `incident.handoff` 包含按优先级排列的 `checks`、待核对的 `actions` 和尚未完成的 `follow_ups`。清单为空时先检查 `incomplete`。用 `incident.projected_at` 判断快照时间，子任务变化未必改变父 Work 版本。旧版响应缺少该字段时可隐藏面板。清单中的建议不授予执行权限。Work 列表先按资源范围过滤再分页，超出范围的详情请求返回 403。读取当前 Work 按最新目标鉴权，读取历史或交接快照需要覆盖所有轮次的目标资源。重新规划导致越权时，事件流会关闭。详见[值班交接](../plugins/sre/OPERATIONS.zh-CN.md#值班交接)。

匹配 `work.incident_policies` 的根事故通过 `incident.duty` 展示角色、期限、影响和通报。`incident.symptom_seconds` 记录从症状到发现、签收、止损和持续恢复的各段耗时，未知时为 `null`。向 `POST /api/works/{id}/commands` 发送 `type=incident`、`payload.incident.operation` 和当前 `generation`，携带 `If-Match` 与 `Idempotency-Key`。对外授权要求作者以外的操作员同时具备审批权。

通过 `GET /api/works/{id}/experience` 读取事故记录。审批人通过 `POST /api/works/{id}/experience/review` 提交绑定证据的复核。租户级指标见 `GET /api/incident-metrics`。`subject` 按当前目标归属筛选。读取样本需具备历次目标、子任务和关联整改的资源权限。分页游标指向本页最后一条可见事故。另见 [Go 客户端](../pkg/workclient/)和[复核流程](../plugins/sre/OPERATIONS.zh-CN.md#事故复核与推荐)。

### 服务可靠性

在任务中心展开“服务可靠性”，输入精确的服务标识。Viewer 也可以调用 `GET /api/reliability?service=service%3A%2F%2Fprod%2Fchat`。默认查询最近 168 个完整小时。可用 RFC 3339 整点指定 `from` 和 `until`，左闭右开，最多 31 天。超过 500 条发布记录时缩小范围。报告合并权限内的发布账本与按小时上报的指标。先看 `missing_hours`、`toil_hours` 和 `risks`，总量只覆盖已上报时段。

拥有服务权限的 Approver 每小时核对数据后调用 `POST /api/reliability/windows`。[请求示例](reference.md#service-reliability)包含入口、计费、容量、复核、人工耗时和灰度对照。首次写入返回 201，相同内容重试返回 200，同一服务同一小时变更内容返回 422。也可用 [Go 客户端](../pkg/workclient/reliability.go)的 `RecordServiceWindow` 和 `ServiceReliability`。仅上传汇总数与不含敏感信息的标识，原始凭证留在来源系统。

- `target_ppm` 使用百万分比。入口有效请求须满足同一业务 SLO。错误预算消耗率为未达标请求数除以允许的错误请求数。缺失小时、目标变化或分母为零时该比率为空。另查剩余额度及最近一小时消耗。
- 业务影响秒数按受损区间并集计算。GPU 秒包含空闲占用，实际费用按微美元记录，单位成本以总有效请求数作分母。容量余量取末小时就绪容量扣除回退预留，再扣除预测与峰值需求中的较大值。计划发布用 `planned_at`，发布后按同一变更 ID 同时报送灰度与对照组。任一小时或合并后的达标率差为负均提示退化。即便汇总差为零，仍需核对 `regressed_hours`。任一组无流量的小时列入 `unpaired_hours`，不参与合并对照。
- 复核计数需独立核实并显式填零。误报率以已复核的唯一告警为分母，重复通知另计。人工介入与重复事故以事故为分母，按首次发生小时归档一次。人工操作按稳定标识上报次数及总人秒，每类扣除首次后计重复次数。未知观测留空，无人工操作或发布时显式传空数组。

### 离线策略对照

运行 `harness work-bench reliability internal/workbench/testdata/reliability.json -out comparison.json`。[测试输入](../internal/workbench/testdata/reliability.json)在虚拟时钟上比较两套扩容策略。替换为脱敏的每秒入口流量和明确的 GPU 单价，先回放原始流量，再按指定倍数施压。就绪前计费但不接流量，超出当秒容量的请求计为失败。模拟不推断人工复核结果，始终输出 `hold` 并返回 1。

实测时按[输入契约](../internal/workbench/reliability.go)用 `pairs` 替换 `replay`。每对填写 `origin`（`historical` 或 `isolated_load`）、`stratum`、`seconds` 和 `baseline`、`candidate`。每次运行填写独立的 `id`、`policy`、同一对共享的 `traffic_hash`（`sha256:` 加 64 位小写十六进制）、入口请求计数、影响秒数、GPU 秒与费用、`ready_seconds` 及 `review`。每对使用独立流量，两端保持集群配置和请求结构一致。工具核对声明的标识和计数，实测来源仍需人工核验。

实测输入的顶层字段 `tuning_traffic_hashes` 列出两套策略调参使用的流量摘要，合并去重后最多 2048 条。只有双方都没有使用调参流量时才填 `[]`。未提供清单或与评估流量重叠时，返回 `hold` 并标记 `tuning_set_unknown` 或 `tuning_overlap`。此检查只比较已声明的摘要。误报、重复告警或人工介入的绝对次数增加也会阻止进入复核，即使扩大分母后比率有所下降。

评估前结合区域、版本、请求结构与高峰负载选定至少两组样本。为每种来源的每一组设置最少配对数（至少两对）、请求数、已复核告警数和事故数。报告列出分母与候选减基线的差值。任一组退化、证据缺失、样本不足或总体没有收益均返回 1。返回 0 仅表示可进入人工复核，输入非法返回 2。工具不会写入控制器。

## 生产部署基线

- **健康检查** 使用 `GET /healthz` 检查进程存活，`GET /readyz` 检查就绪。团队模式下就绪检查给 PostgreSQL 两秒响应时间，失败返回 503。Worker 和 Scheduler 通过指标端口提供这两个接口。本地模式不检查 PostgreSQL。
- **认证** 生产部署层级或 `HARNESS_ENVIRONMENT=production` 会在合并文件配置后拒绝启用 `dev` 认证，关闭 Work 引擎也生效。仅使用旧的 `HARNESS_ENV=prod` 或 `production` 时，仍允许显式设置 `HARNESS_ALLOW_DEV_AUTH=true`。升级前请配置 Token 或 OIDC。
- **事件接入** 先在 `work.event_sources` 声明发送方，再将 `work.require_source_policy` 设为 `true`。此时 `POST /api/events` 和 `POST /api/sources/{source}/events` 都会拒绝未声明的来源。默认沿用 API 权限。需要签名时，设置 `require_signed` 并用 `secret_env` 指定密钥环境变量名。请求头 `X-Harness-Signature` 的值为 `sha256=` 加原始请求体的十六进制 HMAC-SHA256。已配置密钥的来源始终校验签名。回滚到旧版配置解析器前先移除新增字段。
- **过载与追踪** 监控 `harness_local_wakeup_drops_total` 的 `buffer_full` 和 `redelivery_full`。对账流程可再次唤醒待处理任务。流式分段默认最多并发写入 16 段，满载时可能跳过分段并记录警告，最终结果以已提交的记录为准。OTLP 根采样比例依次检查 `OTEL_TRACES_SAMPLER_ARG` 和 `HARNESS_TRACE_SAMPLE_RATIO`，接受 0 到 1，默认值为 1。

- **存储拓扑**：Local 使用 SQLite 与本地 Artifact；Team 使用 PostgreSQL、S3／MinIO 和 NATS JetStream，按 API、Worker、Scheduler 角色拆分进程并共享同一领域契约。
- **Artifact 保留**：受管保留统一检查业务引用、`retain_until` 和 legal hold，并通过可恢复租约清理；相同前缀的外部 bucket lifecycle 自动到期保持关闭，由数据库引用与保留策略统一决定删除。
- **数据迁移**：采用 Expand → Migrate → Verify → Contract，迁移前备份数据库并停止写入与 Artifact 清理器；使用同一版本的程序升级和校验。LocalStore 沿用独立的 SQLite 升级路径。
- **插件治理**：配置在启动时加载，配置变更通过滚动重启应用；可观测数据源使用带版本的目录并支持 API 在线变更与回滚。Descriptor、健康检查、任务监管、公平并发和 Drain／Stop 由 Host 统一管理。
- **评估隔离**：离线评估使用独立内存账本，与生产租户预算隔离；计划回放使用录制节点结果驱动 Flow 状态机，并对有限循环执行编译与安全检查。
- **安全发布**：通过部署层级、只读调查、DryRun、审批、限定 Scope 和金丝雀逐步扩大自动化范围；回滚切换启用路径并保留已提交事实与兼容读取能力。

### PostgreSQL 运行时回滚

新团队库运行 `harness migrate`，按编号依次安装 `0053_baseline` 至 `0066_inbox_coverage`。按[容量与恢复核验](operations-acceptance.zh-CN.md)检查派发投影、角色和部署预算。升级前排空旧写入者，按[评测、升级与恢复](evaluation-release.zh-CN.md)核对预算和租约。后续在 [migrations](../migrations) 追加新编号的 SQL 文件，执行 `go test ./migrations -run AppendOnly -update-checksums` 登记 SHA-256。每个版本在事务级咨询锁保护下提交结构变更和校验值。所有副本统一版本和应用 schema，运行时设置 `HARNESS_AUTO_MIGRATE=false`，仅授予迁移账本读取权限。迁移账本与调度器退役开关仅允许所有者写入。

完整的 0051 或 0052 旧库需要离线切换。自动启动与 Helm 迁移任务都会拒绝直接转换旧账本。

1. 排空 API、Worker、Scheduler、Artifact 清理器与其他客户端，阻止重连。暂停外部动作，核对预留，保留结果未知的动作供对账。备份数据库、角色及对应的 Artifact。使用在强制行级安全下仍可读取全部数据的专用备份身份，在隔离库验证整库恢复。仅导入数据可能违反循环外键约束。恢复旧备份时，历史函数的 `app.tenant_id` 设置可能需要数据库管理员协助。
2. 使用主库的 schema 和对象所有者，清除登录角色搜索路径中的兼容项，授予创建校验 schema 所需的数据库 CREATE 权限。执行 `harness migrate --adopt-baseline`。命令会核对完整历史、为 0051 补齐四个索引、移除历史视图和两个旧写入触发器、对 `memory_outcomes` 强制执行行级安全，并与临时创建的基线比对结构。为索引、WAL 与复制追平预留空间和时间。锁等待超过五秒或校验失败会回滚整次转换。更早的库需先用对应历史版本升级到 0051，禁止手工修改账本跳过校验。
3. 使用运行身份执行 `harness doctor -checks db,migrations`，核对租户隔离、未结 Work、预留、动作、待发通知及调度器就绪状态，再恢复流量。跨基线回退时停止所有客户端，在独立库恢复切换前备份并配套部署旧程序。核对备份后的新增写入和外部动作后再切换流量，保留升级后的库用于对账。

按副本监控 `harness_db_pool_connections`、`harness_db_pool_limit`、`harness_db_pool_wait_seconds`、`harness_db_pool_canceled_acquires`，总连接上限为各副本之和。所有派发实例升级后再恢复[分池扩容](../plugins/sre/OPERATIONS.zh-CN.md#启用分池扩容)。分池执行器 v5 需要重新审批未执行的 v4 计划，已下发动作必须先读回结果。

退役最后一个补偿调度器时，使用[退役策略](../deploy/k8s/compensation-retirement-gate.yaml)和[退役任务](../deploy/k8s/compensation-retirement-job.yaml)。使用未指定租户的 Read Committed 事务申请退役。等待在途补偿结算，数据库批准退役并关闭新补偿入口后才能缩容至零。恢复前先确认调度器就绪并重设退役策略，具体步骤见[操作说明](reference.md#retiring-the-last-compensation-scheduler)。

## 生产控制平面

事件统一通过持久化收件箱创建 Work。HTTP 接入使用 `schema_version=2` 和 `source_id`。升级前先更新发送方。移除 `HARNESS_WORK_ENGINE_ENABLED`、`HARNESS_EVENT_SHADOW_MODE`、`HARNESS_TRIGGER_MIRROR`，旧的被动配置会阻止启动。只读部署设置 `HARNESS_ACTIONS_ENABLED=false`，生产派发仍需满足策略、审批和范围限制。安全模式默认 `enforce`，`shadow` 也会执行拒绝决定。

旧双库先停写并验证备份，执行 `harness local merge -out NEW_DIR`，清除 `HARNESS_CONTROLPLANE_DB` 后从新目录启动。保留原目录和对应版本的二进制以便回退。

- **部署门禁。** `HARNESS_DEPLOYMENT_TIER=local|staging|production`。`harness validate-config --tier production` 不连接任何外部系统，只按层级评估各开关，并推导出发布阶段（G0 拒绝部署、G2 只读、G3 演练、G4 受限生产、G5 范围内自动化）。生产部署缺少任一保护（自定义策略、审计汇、已知目标与不同审批人检查、动作白名单与范围、健康的必需数据源）时会被拒绝启动，或以*调查模式*运行（动作被保留）。`harness doctor` 检查运行中的部署；`harness release-gate` 对比两份证明；`GET /api/governance/attestation` 返回当前证明，其中的整包 `release_version` 与 `GET /api/service` 一致。
- **集群级准入。** 模型 Run 并发槽位采用事务化预约，多个副本不会超配；预约带 fence、按阶段幂等，并会被回收（run 仍在进行时续期而不是释放）。支持租户加权公平、优先级老化、为紧急止损保留容量、准入期限，以及对 batch 队列的过载拒绝。run 终态事件会立即唤醒所属 Work；轮询和 reconciler 仍是兜底。
- **可观测查询代理（Query Broker）。** 按租户隔离的数据源目录（地址与凭据只是运维配置的引用）；Prometheus/VictoriaMetrics/Mimir、Loki、Tempo、Jaeger 与变更账本 provider；范围与预算检查、熔断、缓存、脱敏、提示注入标记、制品存储和审计。结果状态为 `ok|partial|empty|stale|unavailable|unauthorized|denied`，只有完整的证据包才能支撑“健康”的结论。语义工具：`sre.service_health`、`sre.latency_diagnose`、`sre.error_diagnose`、`sre.dependency_health`、`sre.gpu_health`、`sre.inference_health`、`sre.change_correlation`。
- **动作安全。** 资源身份（别名共享同一把锁，重建的资源使旧审批失效）、descriptor 契约哈希、未知效果会阻断对同一目标的后续写入、演练 / 白名单 / 范围 / 严格预授权、带事件号并需第二人复核的 break-glass，以及用于执行器契约的 `actiontest.Certify`。
- **生产升级。** 切换数据库基线前，先在提供方暂停所有旧副本的写权限，并暂停旧 Worker／Scheduler 的自动结案及 Work 变更入口。等待在途动作提交结果，保留无法确认的动作并交给新版本对账。迁移后用同一版本启动 API、Worker、Scheduler，保持只读，核对 schema、策略和隔离资源上的预生产验证，再为符合上线路径的新实例恢复写权限。回滚版本前重复相同的写入隔离。
- **World 质量。** 采集器健康、来源权威度与冲突检测对生产动作失败关闭；过期事实被保留，不会被删除。
- **Work 图。** 受父 Work 权限上限约束的子 Work、带原子环检测的依赖边、`children` 阶段、取消级联；按证据账本校验的结构化 agent Finding（看独立证据，不按多数票）；Runbook 注册表、由复盘生成的 Improvement Work 和意图路由。
- **事件与协议。** 带版本的事件信封、签名来源、迟到事件处理、可追溯的关联决策与基于拓扑的线索。稳定的事件契约（`?protocol=1`）、统一的 `/api/works/{id}/view`，以及支持断线续传 `Subscribe` 的 Go SDK。事件、分页和快照声明 schema、contract 与 minimum reader 版本；新 SDK 兼容旧 v1 格式，但遇到不兼容版本、损坏帧或序号缺口会停止读取并保留最后有效 Cursor。终态订阅会读取至所捕获快照的 `LastSeq` 后才结束；此边界之后新增的审计事件需要再次订阅。服务按整包发布和升级，调用方不通过 URL 选择能力代次。Run 事件中继逐条持久化成功前缀，Cursor 在行锁后复核租约且不可倒退；接收器每次重试前续租，外部投递仍为至少一次语义。
- **持久恢复与分发。** Go Work SDK、CLI、Desktop 及其 Web 界面按服务器、租户、主体、流和资源持久化 Cursor，事件处理提交后才推进，并拒绝序号倒退或同序号事件冲突。Work Outbox 与状态变更同事务提交，独立 Publisher 通过消息代理分发唤醒并支持失败退避，轮询继续兜底。可选来源对账扩展使用带 fencing token 的数据库 Checkpoint、心跳和过期接管，补回事件复用统一 Ingestor 去重与关联；部分页失败不会推进游标。
- **AI 基础设施。** 基于 UUID 的 GPU 身份（换卡与 MIG 变化）、ECC/NVLink/PCIe 信号、TPOT/E2E/缓存/prefill/decode 信号、prefill/decode 诊断、带守卫的 `serving.scale_prefill|decode`、成本模型，以及 S3/MinIO 制品存储。
- **规则即代码。** `monitoring.rule_validate`、`monitoring.rule_propose`（R0）和 `monitoring.apply_via_gitops`（R2，仅通过 pull request）。

数据库变更是面向 PostgreSQL 与 SQLite 的追加式迁移。CI、确定性 bench 用例和负载预算位于 `.github/workflows` 与 `bench/`。

## 编排

Work 控制面拥有长期目标，同一个 Kernel 拥有其 Run、Step 和 Attempt。Work 所属 Run 及其 Flow 子 Run 通过只读工具调查；生产变更通过 Action Runtime，将策略、审批和派发绑定到当前 Work Generation。Run 预留、所有者关联和激活保留各自的持久恢复边界。

模板可将 `repeat_from` 指向等待阶段。机器目标通过稳定观察窗口后，控制面在同一事务记录本代 Outcome、递增 Generation 并注册下一次等待；Run、Action、费用预算按整个生命周期累计。`inference-continuous` 为推理 TTFT 事件提供这一模式，每代动作需要独立审批。未知副作用先通过只读 Inspect 检查，无法确认则进入人工恢复。自动 WorkBench 场景位于 `internal/workbench/testdata/sglang-continuous.json`，通过脚本化指标和隔离执行器提供可重复的控制面回归。

`inference-incident` 模板并行运行必需的 Mitigation 子 Work 与可选的只读 RCA 子 Work。调用者提供机器恢复目标；Mitigation 通过 `inherit_success` 显式继承，父 Work 独立验证同一目标。恢复与根因裁决分别表达：RCA 可以继续调查，已验证的恢复不依赖根因结论。

Decision Adjudicator v3 规范化裁决输入，并在 API、评分和复盘读取时重新验证当前 Ledger。历史 v2 裁决通过重放和重新裁决进入当前语义。升级时暂停调度和裁决写入、排空旧 Worker，将消费者和 Worker 一并升级后再恢复；回滚保留对既有 v3 记录的读取能力。回滚到不理解 `repeat_from` 的版本前，须暂停循环 Work。

### SRE 全生命周期闭环

```text
Observe → Evaluate Goal → Decide → Plan / Replan → Durable Run
       → Safe Action → Inspect → Outcome → Memory / Improvement → Wait
```

- **止损与 RCA 解耦**：Mitigation 和只读 RCA 使用独立子 Work，恢复由机器 Outcome 判定，根因由 DecisionVerdict 表达，避免“工具成功即恢复”或“根因明确即恢复”的误判。
- **统一事实来源**：Postmortem、WorkEval、API 与 UI 消费同一 DecisionVerdict、Action Ledger 和 Outcome，模型负责组织语言，不创造账本之外的结论。
- **改进以效果关闭**：Improvement Work 关联原事故和整改动作，以规则测试、SLO 稳定、容量达标或配置生效等可验证结果评价实际效果。
- **长期运行低成本**：常规等待、Timer、状态核验和稳定观察窗不调用模型；只有需要推理、重规划或处置时才启动新的 Run。
- **领域能力外置**：SRE、GPU、推理服务、可观测数据源和 Action Adapter 通过 Work Template、Decision Profile 与 Plugin 扩展，通用内核保持稳定。

### 编排 DSL

Profile 可以设置 `strategy: "flow"` 并内嵌 `flow` 图。DSL 编译到现有 Step 引擎：父 Run 只做协调，agent / tool / subflow 节点各自成为子 Run，因此租约、Fence、审批、副作用账本和断点恢复全部复用。并行用子 Run 承载，join 节点汇总；子 Run 继承父 Profile 且只能收窄工具和权限。

```yaml
strategy: flow
tools: [demo.metrics, demo.restart]
max_steps: 40
flow:
  version: 1
  entry: triage
  limits: {max_steps: 20, max_children: 4, max_total_runs: 8, max_depth: 2}
  nodes:
    - id: triage
      type: agent
      role: triage
      tools: [demo.metrics]
      next: [{to: finish}]
    - id: finish
      type: end
      output: "${nodes.triage.output}"
```

节点类型：`agent` / `tool` / `subflow` / `parallel` / `join` / `approval` / `input` / `loop` / `end`。`GET /api/runs/{id}/flow` 返回节点和子 Run 状态；`provide_input` 命令用于回答 `input` 节点。

### 自动生成计划

桌面端不需要手动选择 Profile。自动会话以一个持久的 **plan step** 启动：Planner LLM 通过 `submit_flow` 提交 flow DSL，服务端用 `flow.Compile` 校验、做静态安全与预算分析、按错误自动修复，并把计划固定为 artifact。含副作用或 R2/R3 工具的生成计划会先进入 **plan review** 审批步骤，审批绑定 plan hash；图、输入或工具集变化都会让审批失效。审批通过后才追加 flow step 并执行。模型无法生成合法计划时，回退到显式配置的 runbook 或 ReAct。运行中展示生成计划、节点和子 Run 状态，并内联处理计划审批、flow 审批与 `input` 输入门。

Planner 把自己的输入也视为不可信：目标、会话历史、capability 描述以及失败尝试的节点输出都包在 `<<<DATA>>>` 边界内，并中和聊天模板控制符；工具描述来自插件和租户 MCP，看起来像注入指令的描述会同时从 prompt 和工具 schema 中移除。只要发现可疑输入，就记录在计划上，并强制生成的 flow 走计划审批，即使 `HARNESS_PLAN_APPROVAL=never`。生成的 flow 失败时不会立刻让 Run 失败：最多 `HARNESS_PLAN_MAX_REPLANS` 次，Planner 会拿到失败原因、已执行节点和已完成的副作用重新规划，新计划作为新的 flow generation 执行（全新状态与子 Run；失败的 generation 保留用于审计；plan hash 绑定 generation，旧审批不能复用）。

计划会从历史 Run 中改进。一个在模型生成的 flow 上成功完成的 Run（非 fallback、无注入标记、未被拒绝、无争议、反馈未标错）会被提炼为 *plan exemplar* 记忆（按服务作用域、按内容去重），走正常的记忆生命周期；Planner 会以不可信数据的形式看到与目标和服务最相近的 APPROVED exemplar 与推理模式。每个 Run 记录计划指标（修复、fallback、重规划、审批请求/拒绝、注入、缓存命中），金丝雀和候选门禁会对比 fallback、修复、重规划、拒绝、成功和注入率。路由依次看 hint、请求的模式、点名的动作、正则列表，最后是分类器（默认对标注样例目标做 n-gram kNN，也可接 embedding 分类器；设置 `ClassifierFirst` 可让分类器先于正则）。每个生成或 fallback 的 flow 在审批前都会用模拟成功的子任务做 dry run：默认路径在自身限制内走不完的 flow 会被修复，未经审批就到达的副作用节点会被标出。计划审批附带可读摘要、有序步骤、风险、dry-run 路径，以及与上一 generation（重规划）或 fallback runbook 的 diff。未固定工具的 agent 节点会被固定到只读工具，不再一律按最高风险估计。Token 估算使用典型输出量，同时给出最坏情况。没有重规划和注入标记的计划按租户与输入缓存，命中后会针对当前工具目录重新校验。Profile 的 `planner` 段可以按租户收紧（不能放宽）这些设置：模型别名或模型阶梯、审批模式、节点/调用/Token/修复/重规划上限，以及按服务或目标正则匹配的 fallback 规则。

## Agent 运行时

单次 Agent 运行如何保持有界、高效、受控。

### Agent 循环防护

- **Run 预算**：每个推理步之前 kernel 读取本 Run 的模型用量。达到 `HARNESS_RUN_MAX_COST_USD` / `HARNESS_RUN_MAX_TOKENS`（或 profile 更严格的 `run_limits.max_cost_usd` / `max_tokens`）的 80% 时，模型会收到 `[kernel notice]` 和"立即结论"指令；用满时 kernel 自己写最终答复（结果中带 `stopped`：截至当时的假设和最近的工具结果，标记为 UNVERIFIED）并跳过复核。下次调用的预留超过余额时，网关可能提前拒绝调用。
- **只读调用并行**：一次响应请求多个工具时，若额外调用均已注册、对 agent 可见、无需审批、只读且不是重复调用，则与第一个调用一起放进 kernel 自有的 `harness.parallel` 步骤中并发执行（对模型隐藏，模型直接调用会被拒绝），上限 `max_parallel_tools`。每个调用各自成为一条观察（`obs:step<N>.<K>`），某个调用失败或在规划后发生变化只影响它自己。未执行的调用（有副作用、需审批、重复）记录在步骤摘要的 `deferred_not_run` 中；有副作用的调用始终单独走审批。
- **工具错误即观察**：只读调用的永久性失败（参数错误、资源不存在、权限）变成 `outcome=error` 的观察交给 agent 调整，不再让 Run 失败；可重试的瞬时错误仍按步骤重试，有副作用的调用保持 unknown-effect 处理。
- **修复反馈**：无法使用的响应（无法解析的工具调用、不符合 schema 的参数、无效决策、不存在的工具）以 `[correction]` 的形式把具体问题（及可用工具列表）回传给模型，每次尝试最多两次，之后才重试步骤；修复记录写入步骤摘要。
- **重复与停滞防护**：完全相同的调用（工具+规范化参数）已执行 `max_repeats` 次，或曾被拒绝、驳回、过期的，不再执行，而是记录为跳过的步骤并指向之前的结果。连续 `stall_steps` 个工具结果没有新内容（重复、错误、相同输出）时提示 agent 换思路；达到两倍时，再请求工具会被 kernel 结论替代。
- profile 可在 `run_limits` 下按 agent 设置（`max_cost_usd`、`max_tokens`、`max_repeats`、`stall_steps`、`max_parallel_tools`），只能比进程配置更严格。

### Agent 循环性能

- **上下文重建**：每个推理步都从 Run 历史重建上下文，以保证重试时完全确定。artifact 不可变，worker 会缓存自己写入和读取的 artifact（LRU，`HARNESS_ARTIFACT_CACHE_BYTES`），每步只需读取新增内容。同一 Run 的步骤本来就会在一个 worker 内连续执行（最多 20 步后才交回队列）。
- **Prompt 缓存**：历史区在步骤之间只会追加，因此请求在其末尾额外标记一个缓存断点（系统/工具前缀已有一个）；账本、提示和指令都放在断点之后。提供自动前缀缓存的厂商会忽略该标记。
- **工具筛选**：可见工具超过 `HARNESS_TOOL_TOP_K` 时，模型看到每个 Run 固定的一组工具：本 Run 用过或加载过的、内置工具、请求中点名的，再按与请求的词重叠排序补足；其余列在 `[more tools]` 中，可用 `harness.load_tools` 加载。选择在步骤之间不变，缓存前缀保持有效；任何可见工具仍会被接受。
- **模型路由**：配置 `HARNESS_MODEL_ROUTINE_ALIAS` / `HARNESS_MODEL_ESCALATED_ALIAS` 后，首次分析、可能或被要求的结论、停滞、结论被驳回后的那一步以及修复使用升级 alias，其余步骤使用常规 alias（步骤摘要中的 `model_tier`）。flow 节点自带的 alias 优先。
- **自适应停止**：账本收敛时（有 VERIFIED 且置信度 ≥ 0.8 的假设，且没有其他开放假设），在步数上限或停滞防护介入之前提示 agent 给出结论。
- **按 token 预算压缩**：除每 N 个工具步压缩一次外，未压缩结果超过 `HARNESS_COMPACT_TOKENS` 时也会压缩（此时只保留最新一个结果原文）。默认压缩器（`deterministic-v2`）每条结果一行、以可引用的 ref 开头，大的 JSON 对象按顶层字段呈现；被压缩的 ref（包括批量步骤的子调用）仍可引用。
- **只读调用提前执行**（`HARNESS_SPECULATIVE_TOOLS`）：完整模型流通过校验并记账后，若它可见、只读、无需审批且不是重复调用，就立即开始执行；执行同一调用（版本、风险、参数都相同）的工具步直接取用结果。未被使用的结果两分钟后过期；有副作用的调用从不提前执行。
- **可观测性**：每个步骤摘要带 `timings_ms`（queue、context、model、review、tool），并与提交耗时一起导出为 `harness_step_phase_seconds{kind,phase}`；`harness_agent_loop_events_total{event}` 统计修复、循环防护、提示、批量、收敛、路由、压缩、提前执行和 artifact 缓存命中。Run 结果中带 `loop`（步数、模型请求数、token、花费）。

### 沙箱

`harness.sandbox.exec` 在本 Run 的沙箱中执行命令（`command` 用 `sh -c` 执行，或用 `argv`）：输入的 `files` 写入 `/workspace`，该目录在本 Run 的多次调用间保留，不与其他 Run 或租户共享；执行后返回退出码、stdout、stderr 以及 `outputs` 列出的文件。它用于处理 agent 已经拿到的数据；对生产环境的修改仍然只能通过带类型的工具和审批。

- **安全基线**：不带 harness 的环境变量和凭据（只有请求里显式设置的变量），网络为 `none`，根文件系统只读，非 root 用户，去掉所有 capability，开启 `no-new-privileges`，限制 CPU、内存、进程数、时长和输出大小。工作区文件通过 `os.Root` 读写，命令留下的符号链接无法指向宿主机文件。结果视为不可信（T4）；工具风险为 R0，无需审批，并且不会被提前（推测）执行。
- **后端**（`sandbox` plugin 类型）：`container` 每次调用启动一个新的 docker 或 podman 容器（gVisor 用 `extra_args: [--runtime=runsc]`）。服务端通过 `sandbox: {name: container, config: {...}}` 开启（见 `deploy/harness.example.yaml`）；桌面运行时通过 `HARNESS_SANDBOX_RUNTIME=docker|podman` 和可选的 `HARNESS_SANDBOX_IMAGE`（默认 `python:3.12-alpine`）开启。超过 `workspace_ttl`（24h）未使用的工作区会被删除。harness 本身运行在容器中时，`root` 必须是容器守护进程可以挂载的路径。
- **MCP stdio 服务器**不再继承 harness 的环境变量：只拿到基础变量（`PATH`、`HOME`、语言区域、临时目录）和配置里的 `env`；运维配置中写一个不带值的 `KEY` 可透传该变量，租户自行安装的服务器不能这样做。

## 记忆

Agent 记住什么、记多久，以及记忆如何保持最新。

### 记忆分层

| 层级 | 生命周期 | 内容 | 写入方 |
|---|---|---|---|
| 工作记忆 | 单个 Run | agent 的笔记：已确认的事实、约束、待查项；以及假设账本 | scope 为 `run` 的 `notes` |
| 短期记忆 | 单个会话（分支） | 最近 `HARNESS_SHORT_TERM_MESSAGES` 条消息原文、更早轮次的摘要、会话笔记 | scope 为 `session` 的 `notes` |
| 长期记忆 | 租户 | 事件、修复方案、推理模式、计划范例、agent 提议的事实（organization / service / incident） | consolidator、运维人员、scope 为 `long_term` 的 `notes`（作为 CANDIDATE） |
| 个性化记忆 | 单个用户 | 发起 Run 的用户的稳定偏好（语言、格式、默认值） | scope 为 `user` 的 `notes`，或用户通过 `/api/me/memories` 管理 |

- **笔记**：agent 在 `THOUGHT` 行或结论中写 `"notes":[{"key","value","scope"}]`；重复写同一个 key 即更新，值为空即删除。kernel 从已存储的决策重建笔记，因此重试和压缩后依然存在，并在数据边界内以 `[working memory]` 小节呈现。每层最多 24 条、每条 500 字符。
- **短期记忆**：Run 结束时的会话笔记写入其结果（`memory.session`）；同一分支的下一轮从最近一个完成轮次的笔记开始，因此分叉出的分支只看到自己的历史。
- **个性化记忆**：用户发起的 Run 完成后，其 `user` 笔记按 key（`pref:<key>`，`APPROVED`，`restricted`）为该用户新建、强化、修订或撤销。所有者的语义偏好使用独立发布路径；其他 Memory 不能借此绕过机器验证和人工审批。个性化记忆只在该用户自己的 Run 中以 `[about the user]` 小节呈现，共享检索和其他用户不可见，偏好永远不能授权任何操作。用户通过 `GET /api/me/memories`、`PUT|DELETE /api/me/memories/{key}` 管理自己的偏好。
- **agent 提议的长期记忆**：已完成且未被否定的 Run 中的 `long_term` 笔记成为 CANDIDATE 记忆，subject 为 `note:<key>`。受信机器主体通过 `/verify` 写入固定版本的不可变验证记录并转为 VERIFIED；审批者再通过 `/approve` 以 `expected_version` 发布为 APPROVED。普通 semantic 可召回 VERIFIED/APPROVED，procedural 仅召回 APPROVED；CONTESTED、STALE、REVOKED、SUPERSEDED 不参与召回。

### 记忆更新机制

- **强化而非重复**：在同一 scope 中再次写入相同内容，或写入同 subject、近似重复（embedding 余弦 ≥ 0.95；无可比 embedding 时词元重叠 ≥ 0.85）且验证程度不高于已有记忆的内容时，若来源是新的，则记为对已有记忆的一次强化（`reinforcements`、`last_reinforced_at`，合并 `source_refs`）。被强化的记忆排序略微提升（最多 ×1.3）。
- **修订**：`PATCH /api/memories/{id}`（approver；`expected_version`、`title` 和/或 `content`、`reason`）写入新版本，执行脱敏和投毒检查并重新生成向量与检索词。受控 Memory 修订后重新进入 CANDIDATE，旧验证和审批不继承；个人语义偏好仍由所有者路径发布。旧版本保留在 `agent_memory_versions` 中用于审计，但固定版本进入上下文前仍会复核当前版本。
- **访问与关系**：Get、List、Search、Personal 和固定版本读取都在排序、截断前执行租户与 ACL 过滤；空 ACL 和缺失主体默认拒绝。冲突与取代使用显式关系并做版本、租户和环校验；反馈触发的整理保持幂等。

### 记忆整理

长期记忆会“腐烂”：重复堆积、事实变化、经验被推翻、条目无人使用。整理器（`internal/curate`）是一次离线的“做梦”式整理，按运维场景的要求设计：

- **只提建议。** 建议说明要搁置哪些记忆、为什么；由审批者应用或驳回（`POST /api/memory/curation/{id}/decide`，审批者角色）。在此之前不会有任何改动。应用后记忆变为 STALE；恢复必须基于新证据重新机器验证，再按类型要求审批，CLI 不能直接恢复发布。如果建议提出后其中某条记忆被修改，应用会返回 `proposal_outdated` 且不做任何改动。
- **不写任何文字。** 它从不起草、合并或改写记忆，所以被污染的运行无法通过这条路径把内容写进记忆。
- **证据来自运行记录。** 信号按强度排序：`refuted_by_history`（至少 2 次之后的、同一服务的、独立验证为 SUPPORTED 的运行推翻了这条经验，且没有运行支持它；没有 SUPPORTED 结论的运行不算数）、`superseded_fact`（同一范围、措辞相同、数字不同，且有更新的记忆）、`duplicate`（同一范围内词元相似度 ≥ 85%，保留验证更充分、更新的那条）、`unused`（90 天内未创建、修改、强化或被检索）。一条记忆只出现在它最强的发现里；个人记忆从不检查。
- **幂等。** 一个发现由信号和确切的记忆版本标识：只提出一次，被驳回的发现只有在其中某条记忆变化后才会再出现。单次最多 50 条。
- **触发方式。** `POST /api/memory/curation/run`（operator）、`harness memory curate`、桌面端**记忆 → 智能体学到的 → 立即检查记忆**；本地模式下，启动 1 分钟后检查一次，之后每隔 `HARNESS_CURATE_INTERVAL`（默认 24h，`off` 关闭）。团队服务端没有按租户的调度器，按需运行。建议存放在 `memory_curation_proposals`（行级安全，本地存储里是 JSON 对象）。

### 记忆检索

固定记忆和历史 `harness.memory_search` 结果在进入模型上下文前重新检查租户、ACL、当前版本、生命周期、有效期、环境和数据级别；个人固定记忆还必须属于发起 Run 的用户。原始 Artifact 保留为不可变审计记录，历史摘要与笔记始终作为不可信上下文；当前 Work、Evidence、DecisionVerdict 和 Outcome 继续承担权威事实语义。

- **历史运行搜索**：`harness.run_search`（R0，`query`，可选 `service`、`status`、`limit` ≤ 10）搜索已结束的运行——当时的问题、结论和假设——这样即使没人把某次排查提升为记忆，智能体也能找到它是怎么结束的。可见范围是调用者自己的对话和非用户发起的运行（触发器、定时、Work），看不到其他用户的对话，跳过 flow 的子运行和调用方自己，会脱敏，并标注为“历史”而非证据。它扫描最近的已结束运行（默认 300 条、6 秒预算），文本带缓存，被截断时会明确说明；数据库全文索引可以去掉这个上限。

- **运行中检索**：第一个推理步看到的是按目标检索出的记忆。`harness.memory_search`（R0，参数 `query`，可选 `service`、`top_k` ≤ 10）用 agent 之后掌握的信息（假设、报错信息、组件）走同一条检索流水线（硬过滤、全文/向量/依赖图三路召回、RRF、信任与 profile 排除、冲突消解）。结果作为“需验证的过往经验”返回，带 `memory:<id>@<v>` ref；这些 ref 可被引用，并作为记忆证据交给独立验证器。工具可见时，停滞提示会建议检索记忆。
- **模型 embedding**：`http` embedder 调用任意 OpenAI 兼容的 `/embeddings` 接口（`base_url`、`model`、`api_key_env`、`dimensions`、`timeout`），带小型查询缓存；调用失败时检索跳过向量分支。向量身份是完整的 `(model, version, dimensions)` 描述符，不同描述符不比较、不去重；切换后由 consolidator 的 indexer（`index`，默认开启；`index_batch`，默认 50）按批重建，APPROVED 优先。
- **上下文边界**：所有固定 Memory（包括个人偏好与 Plan）的标题和正文都放入独立 `<<<DATA>>>` 不可信边界；伪造结束标记和聊天模板控制符会被中和，注入迹象写入 PromptManifest。清单同时记录状态、数据分级、环境、适用条件、验证引用和 Embedding 描述符，但不包含 ACL 主体。
- **中日韩文本**：分词把 CJK 连续字符切成重叠的二字组，全文检索（Postgres 写入 `search_terms` 并纳入 `search_tsv`）、本地存储的匹配和哈希 embedder（`hash-uni-bigram-v2`）都能在不依赖分词器的情况下命中 CJK 片段。缺少检索词的记忆由 indexer 补齐检索词。
- **本地全文召回**先按租户筛选，再按更新时间和 ID 降序取候选。最多检查 10,000 条，存在额外匹配时在请求的覆盖统计中标记截断。排序评分前仍需通过权限和适用性检查。高频词可能让 SQLite 参与排序的索引匹配数超过返回的候选数。

## 推理质量

对 Agent 显式的决策轨迹（计划、带置信度的假设、校验）进行打分、复用和改进；评分依据来自持久账本与可检查引用，不依赖模型提供方隐藏的推理。

- **量化**：每个结束的 run 由 consolidator 打分，收到反馈后重新打分。指标包括：校准度（以 VERIFIED/REFUTED 结束的假设的 Brier 分数）、证据支撑率、重复工具调用、到首个结论的步数、最终校验结论和综合质量分。离线回放用同一套打分；若候选版本在 holdout 上的校准度、证据支撑率、冗余率或质量分退化，发布门禁直接不通过。
- **引用校验**：每条 observation 头都带有自己的引用 `obs:step<N>`，证据为 `kv:<key>@<v>`，记忆为 `memory:<id>@<v>`。kernel 会把 `supports`、`refutes`、`evidence_refs` 中的每条引用与本次请求实际给模型看的内容对照解析（`obs:4`、`obs:<tool>`、offload handle 等别名会归一为标准形式）。指向不存在内容的引用存为 `unresolved:<原文>`，不计入证据支撑。没有有效引用就被判为 VERIFIED/REFUTED 的假设记为无据结论；VERIFIED 结论如果 verification 和已证实的假设都没有有效引用，视为模型自封：打分和统计按未验证处理，不算成功，也不会被提炼成模式。引用有效率、无据假设率和无据结论率会汇总进 summary，纳入发布门禁和金丝雀门禁，并在改进循环中触发 `citation` playbook 提示。
- **独立复核与回溯**：最终的 task 结论由不是它作者的校验器复核。规则层（始终开启）要求每条 VERIFIED/REFUTED 断言都引用真实存在的证据，失败的工具调用或单独一条记忆都不算证据，VERIFIED 结论至少要有一条被支持的已证实断言；可选的模型裁判（`HARNESS_VERIFIER_MODEL_ALIAS`，独立 prompt，看不到 agent 的历史）逐条判断所引证据是支持、矛盾还是不足。未获 SUPPORTED 的结论会通过 kernel 专属的 `harness.conclusion_review` 步骤（对模型隐藏，模型主动调用会被拒绝）退回 agent，最多 `HARNESS_REASONING_MAX_BACKTRACKS` 次，相关假设在假设账本中标为 CHALLENGED；否则 Run 完成，报告写入 `independent_verification`，未被接受的答案会被明确标注。打分时独立结论优先于 agent 自评：被反驳或证据不足的结论不算成功，也不会被提炼。
- **多假设与自一致性**：调查过程中 agent 在 THOUGHT 行里列出竞争假设（id、状态、概率）；kernel 从本 Run 的决策重建假设账本并在每一步展示，促使 agent 在开放假设间做区分性检查，首个假设被证伪时回到下一个。`HARNESS_REASONING_SAMPLES` > 1 时，最终 task 结论会采样多次，取一致结论最多的一簇；一致率低于 `HARNESS_REASONING_MIN_AGREEMENT` 视为证据不足并触发复核。
- **事后校准**：每个 Run 记录假设最初声明的置信度及最终结果（有独立结论时以其为准）。按租户 profile 用近期 Run 拟合保序回归校准器（优先使用经独立复核的样本）；kernel 在原始置信度旁记录校准后的值，并告诉模型其声明的置信度过去的实际命中率；summary 报告 ECE 和校准后 Brier，ECE 或被反驳率上升会让门禁不通过。
- **归纳式 Playbook**：在 `reasoning_improver` 任务上配置 `inducer_model_alias` 后，改进循环会把最差 Run 的摘要（假设及结论、工具、校验器意见，不含原始工具输出）交给模型归纳通用指导语。点名资源或 Run、像注入指令、削弱审批/复核/校验/信任规则、或与已有行重复的条目都会被拒绝；没有可用条目时退回模板指导语。候选版本仍需通过 holdout 门禁、非提议者审批和金丝雀。
- **复用**：已完成、未被反馈否定且校验结论为 VERIFIED 的 run，会被提炼为*推理模式*，即一条 procedural 记忆。内容是按顺序检验过的假设及各自结论，以及得出首个结论前用到的工具。它走正常的记忆生命周期（CANDIDATE → 机器验证为 VERIFIED → 人工审批为 APPROVED），每条模式都要人工审批。每条记忆的成功率和 Wilson 下界，按检索过它的 run 统计。
- **模式效果**：按同一服务中没用到该模式的 run 的成功率作为基线来比较，而不是用绝对成功率。模型显式引用（evidence 或假设 refs 里的 `memory:<id>`）的样本足够时，以引用为准。比基线显著且明显更差的模式会被排除。被排除的模式仍按 `reasoning.pattern_probe_rate`（上限 0.2）确定性地放给一小部分 run，这些 run 达到基线就恢复。已失效的条目会被清掉；列表到 500 条上限时，只保留证据最强的。运维人员也可以手动提议排除或恢复。
- **轨迹结构**：假设带稳定 `id`，换个说法也按同一个算。置信度覆盖率和结构化比例纳入度量、门禁和诊断；已定论但没给置信度的假设按 0.5 预测计。
- **改进**：`reasoning_improver` 定时任务（或 `POST /api/reasoning/improve`）会诊断薄弱维度和表现差的 APPROVED 模式，并提出一个 profile 候选版本，只改 `reasoning.playbook` 和 `reasoning.patterns_excluded`。playbook 是固定的、与领域无关的指导，≤2000 字符，经过投毒检查，并放在信任规则之前渲染。诊断时会排除 holdout 用例对应的 run。候选版本走现有流程：holdout 门禁 → 由非提议者的人工审批 → 灰度与自动回滚。灰度监控还会比较灰度组和对照组的推理质量，退化超过阈值就自动回滚；该检查默认开启，两组各至少 20 个已打分 run 才会判定。该循环从不审批、不发起灰度、不晋升，且同一时间只提一个变更。
- **保留期**：`retention` 任务按 `reasoning_retention`（默认 90 天）清理推理分数。
- **API**：`GET /api/reasoning/summary`、`GET /api/reasoning/runs/{run_id}`、`GET /api/reasoning/patterns`、`POST /api/reasoning/patterns/{memory_id}/exclude|reinstate`（operator）、`POST /api/reasoning/improve`（admin）。桌面端同样打分和提炼，但只在手动触发时改进。

## 触发器、策略规则与动作闭环

- **触发器**（`triggers:`）：`POST /api/triggers/{name}` 把 Alertmanager、Grafana、PagerDuty、CI 等 webhook 转成运行。`items` 拆分事件，`filter` 过滤噪声，`resolve` 事件只追加证据。去重窗口内的重复事件以证据形式注入已有运行而不是新建；去重通过数据库共享，多副本结果一致。支持 HMAC 签名（`X-Harness-Signature: sha256=…`）和按触发器限流。`schedule:` 触发器在多个 scheduler 副本间每个周期只创建一次运行。
- **规则化策略**（`policy: {name: rules}`）：按工具、来源、标签、风险、环境、目标、参数、时间窗、频率和影响面匹配，最严格的命中规则生效，框架底线始终生效。环境按每次调用解析并绑定进 action intent。
- **时间与环境上下文**：运行固定 `now`、故障时间窗、服务和标签（`POST /api/runs` 的 `context`，或由触发器渲染）。`context_provider` 插件在每个运行开始时补充拓扑、归属和近期变更，结果固定用于回放，并作为不可信数据渲染。配置了 `time_args` 的工具在模型未给出时间时自动补齐时间窗。
- **校验与补偿**（`tool_overlays.<tool>.lifecycle`）：副作用执行后内核轮询校验工具直到 `expect` 成立；校验失败时提出补偿动作，补偿始终需要审批。
- **大输出**：超大的工具结果存为 `tool-output` 制品并生成结构化摘要（日志级别、时间范围、高频模板；JSON 结构与数值统计），模型通过 `harness.artifact_query` 查询其余部分（head、tail、lines、grep、JSON path、时间范围）。
- **不可信输出**：所有工具结果、人工证据和压缩摘要都包在由内容哈希生成 id 的 `<<<DATA id=…>>>` 边界里，内容本身无法提前闭合；聊天模板控制符会被转义，像指令的文本（复用记忆投毒规则）在 prompt、observation 和 prompt manifest 中标记为 `injection_suspected`。内容只标记不删除。上下文压缩会在截断之外保留落盘 handle、校验结论和这些标记。
- **路由**：规划失败时，依次由上下文提示、模型请求的模式、配置的正则以及目标中提到的有副作用工具决定走兜底 flow 还是 ReAct。

桌面端从数据目录下的 `harness.local.json`（或 `HARNESS_LOCAL_CONFIG`）读取同样的 `policy`、`triggers`、`context_providers`、`tool_overlays` 配置。

### 谁能看到什么（团队服务端）

角色决定调用者能*做*什么；另一条规则决定他们能*看到*谁的数据。

- 用户的对话以及其背后的运行属于该用户：租户里的其他成员（包括 operator）访问这些会话、运行、事件、流、附件和推理记录时得到 `404`（和 id 不存在时一样），会话和运行列表也只包含自己的。
- 没有用户发起的运行（触发器、定时、Work 及其阶段、系统派生）属于共享的运维工作，以发起者 `system` 存储；来源无法识别的运行仅管理员可见。管理员可见全部。
- 审批者可以打开带有审批请求的运行，并只读查看有待审批事项的会话；收件箱里能看到所有待审批事项，以便判断要批准什么。在那条运行上，审批者只能发出审批决定（`approve_tool`、`reject_tool`、`resolve_unknown`、`override_result`）——取消、暂停、重试、分叉、反馈等仍归运行的所有者（返回 `403 approver_scope`）。其他用户只能看到自己运行上的审批。
- 溯源图里，run、step、thought 节点带有其运行发起者，只对共享运行和调用者自己的运行显示；无法识别归属的节点会被隐藏，其他用户的个人记忆标题及其 shard 也一样。
- Work 以及 world/事件接口按设计是共享的（受角色约束、全租户可见），并且没有任何路由能把一个已有的私人对话运行关联进 Work。
- 创建接口的幂等键只对调用者本人有效。
- 本地单用户运行时不受影响（它的 token 是管理员）。

## 测试

```bash
HARNESS_PG_TEST_URL=postgres://localhost/harness_test go test -race ./...
harness work-bench run bench/cases
```

CI 门禁围绕正确性、兼容性、故障恢复和性能预算组织：

- **gofmt、go vet**（包括 `-tags=integration`）。
- **单元测试**：SQLite 与 PostgreSQL，普通模式和 `-race` 各跑一遍。
- **迁移只能追加**：`migrations/checksums.sha256` 固定每个已发布迁移的校验和。新增迁移后执行 `go test ./migrations -run AppendOnly -update-checksums` 记录；修改已记录的迁移会让构建失败。
- **升级兼容**：`TestUpgradeKeepsOldRecordsReadable` 校验离线转换后的 Run、Memory 和 Work。迁移套件覆盖 0051、0052、结构漂移、并发初始化与增量迁移失败重试。
- **故障注入**（`go test -tags=integration ./internal/orchestration -run Fault`）：三个副本同时处理同一批 Work，期间随机崩溃、提交成功但返回错误、执行器在生效前或生效后超时。门禁要求：每个副作用最多下发、生效一次；需要审批的动作不会在无审批时下发；每个 SUCCEEDED 的 Work 都有 SATISFIED 结果；其余 Work 只能因“副作用未知”停在 BLOCKED 等人处理。日志会打印随机种子，设置 `HARNESS_CHAOS_SEED` 可复现。
- **基准与压测**：先跑 bench 用例，再跑 `harness work-bench load`，输出 Work 创建、事件关联、唤醒延迟（Work 到期到被 orchestrator 开始处理）和世界快照的 p50/p95/p99 与吞吐，超出 `-budget` 文件中的预算即失败：

```bash
harness work-bench load -budget bench/load-budget.json            # 临时 SQLite
HARNESS_DATABASE_URL=postgres://localhost/scratch harness work-bench load -store postgres -works 2000 -events 20000
```

CI 对 SQLite 执行两次相同的压测。延迟门禁将临时数据库和 WAL 放在 Linux tmpfs 上（`TMPDIR=/dev/shm`），避免运行器磁盘延迟干扰控制面测量。`bench-results` 中的 `load-sqlite.json` 记录门禁结果，`load-sqlite-disk.json` 记录运行器临时磁盘上的结果。两次压测出现操作错误都会失败，磁盘延迟仅供排查。要验证部署卷的延迟预算，请将 `TMPDIR` 指向该卷上的目录，再执行上面带 `-budget` 的命令。

`-store postgres` 请指向已迁移的临时库：压测会以租户 `load` 写入 Work、事件和事实。

未设置数据库时，数据库相关测试自动跳过。真实模型 tool-call 探针会调用实际 Provider，并在模型没有返回合法 `submit_flow` 计划时以非零退出：

```bash
ANTHROPIC_API_KEY=sk-ant-... go run ./cmd/plancheck -goal "审批后重启 checkout"
```

### 发布打包

推送 `v*` 标签会发布三平台的命令行二进制和桌面应用（macOS `.dmg`/`.zip`、Linux `.tar.gz`、Windows `.zip`），并附 `SHA256SUMS.txt`。macOS 应用仅做了 ad-hoc 签名、未公证，Windows 版未签名，首次启动系统会要求确认。本地构建：`desktop/build.sh && desktop/package.sh`（`DESKTOP_VERSION=v1.2.3` 指定版本）。
