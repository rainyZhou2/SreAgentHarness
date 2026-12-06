<h1 align="center">SreAgentHarness</h1>

<p align="center">
  <strong>面向 SRE Agent 的持久执行运行时</strong><br>
  从告警排查、生产变更审批到恢复验证，全流程可追踪、可审计。
</p>

<p align="center">
  <a href="https://github.com/rainyZhou2/SreAgentHarness/actions/workflows/ci.yml"><img alt="main 分支的 CI 状态" src="https://github.com/rainyZhou2/SreAgentHarness/actions/workflows/ci.yml/badge.svg?branch=main"></a>
  <a href="go.mod"><img alt="Go 1.26" src="https://img.shields.io/badge/Go-1.26-007D9C?logo=go&amp;logoColor=white"></a>
  <a href="desktop/README.zh-CN.md"><img alt="桌面端 · Wails" src="https://img.shields.io/badge/Desktop-Wails-9C2B3D?logo=wails&amp;logoColor=white"></a>
  <a href="#快速开始"><img alt="存储 · SQLite 和 PostgreSQL" src="https://img.shields.io/badge/Storage-SQLite%20%2F%20PostgreSQL-4169A1?logo=postgresql&amp;logoColor=white"></a>
  <a href="deploy/k8s/harness.yaml"><img alt="部署 · Kubernetes" src="https://img.shields.io/badge/Deploy-Kubernetes-326CE5?logo=kubernetes&amp;logoColor=white"></a>
</p>

<p align="center"><a href="README.md">English</a> · 简体中文</p>

<div align="center">

[快速开始](#快速开始) · [事故演示](#事故演示) · [桌面客户端](#桌面客户端) · [架构](#架构) · [部署](#部署) · [配置](#配置) · [API](#api)

</div>

<p align="center">
  <a href="docs/images/desktop-work-outcome.zh-CN.png"><img src="docs/images/desktop-work-outcome.zh-CN.png" alt="桌面端 Work 详情页显示事故处理成功、错误率恢复已验证、回滚动作已执行" width="900"></a><br>
  <sub>模拟 checkout 事故通过恢复验证后，桌面端显示 Work 成功。</sub>
</p>

## 快速开始

### 桌面应用

可以从 [GitHub Releases](https://github.com/rainyZhou2/SreAgentHarness/releases) 获取桌面构建，也可以在仓库根目录从源码构建并启动。

```bash
desktop/build.sh run
```

桌面应用会启动内置的 SQLite 运行时。各平台依赖和打包方法见[桌面端指南](desktop/README.zh-CN.md)。

### 本地 CLI

在仓库根目录使用 Go 1.26 启动单用户运行时，数据保存在内置 SQLite 中。

```bash
go run ./cmd/harness local
```

另开一个终端启动对话，可以输入 `diagnose high latency service=checkout` 试用。

```bash
go run ./cmd/harness chat
```

运行时首次启动会创建数据目录和私有 token，并打印 API 调用方式。未设置 `ANTHROPIC_API_KEY`、`GEMINI_API_KEY` 或 `HARNESS_OPENAI_BASE_URL` 时使用内置规则模型。可设置 `HARNESS_LOCAL_WEB=off` 关闭默认的 `web.fetch` 工具，或设置 `HARNESS_LOCAL_PROMETHEUS_URL` 加入只读的 `prom.query` 和 `prom.alerts`。使用 `-data DIR` 和 `-addr HOST:PORT` 可覆盖本地默认值。监听非回环地址需设置 `HARNESS_LOCAL_ALLOW_REMOTE=true`。

### 团队服务端

多租户服务端需要 Go 1.26 和 PostgreSQL 14 或更高版本，NATS 可选。

```bash
createdb harness
HARNESS_DATABASE_URL=postgres://localhost/harness go run ./cmd/harness all
```

接入模型：

```bash
ANTHROPIC_API_KEY=sk-ant-... HARNESS_DATABASE_URL=postgres://localhost/harness go run ./cmd/harness all
```

演示（创建 Run → R2 审批 → SSE → 结论）：

```bash
scripts/demo.sh "remediate high latency service=checkout"
```

默认使用 `dev` 认证，只监听回环地址。

<details>
<summary>本地 CLI 命令与维护</summary>

| 命令 | 作用 |
|---|---|
| `harness local init` | 选择模型提供方，用只读请求（不消耗 token）测试密钥，并保存到 `<data>/local.env`（权限 0600）。真实环境变量始终优先于该文件。 |
| `harness chat` | 终端内交互聊天，审批内联完成（`/approvals`、`/approve N`、`/resume`、`--yes`）；也可连接团队服务端（`-server`、`-token`）。 |
| `harness memory list \| set KEY VALUE \| rm KEY` | 查看和编辑智能体记住的个人偏好（桌面端在**记忆**页提供同样功能）。 |
| `harness memory review \| show ID \| approve ID \| reject ID [原因] \| archive ID` | 审核智能体提议记住的内容（CANDIDATE 与已机器验证的 VERIFIED 记忆）。人工 approve 只接受 VERIFIED，并通过固定版本审批端点发布为 APPROVED；普通 semantic 可召回 VERIFIED/APPROVED，procedural 必须 APPROVED。reject/archive 统一撤销，STALE 不能由 CLI 直接恢复发布。ID 可缩写为唯一前缀。 |
| `harness memory curate \| suggestions \| apply ID \| dismiss ID` | 查找值得搁置的记忆并审核建议（见“记忆整理”）。`apply` 把它们置为 STALE，恢复需要新证据和重新机器验证；`dismiss` 保留它们，同一发现不会再次提出。 |
| `harness compact-eval [-runs N]` | 用固定的排障历史衡量压缩器保留了什么：关键事实召回、模型看到的内容、引用保留、注入泄漏。未配置模型时只测确定性基线，并明确说明模型压缩器没有运行。 |
| `harness local doctor` | 检查数据目录、token、数据库完整性与版本、端口、磁盘占用、模型密钥和 Prometheus；有失败项时退出码为 1。 |
| `harness local backup [-out F]` | 运行中也能做一致性备份（数据库快照、事件日志、产物）；备份不含 token 和 API key。 |
| `harness local restore FILE` | 恢复备份；原数据目录保留为 `<dir>.before-restore-<时间>`，凭据保留在本机安装上。 |
| `harness local prune [-older-than 30d] [-yes]` | 删除过期的仅用于回放的产物（完整提示词、原始模型响应、清单）；运行结果、步骤、工具输出、记忆和事件日志保留。不加 `-yes` 只预览。 |
| `harness version` | 构建版本。 |

同一数据目录同一时间只能有一个 harness（加锁，第二个会被拒绝）。数据库记录结构版本：升级前会先复制为 `harness.db.v<N>.bak`，由更新版本写入的数据库会被拒绝而不是被改写。配置了真实模型时，长时间诊断会用模型生成的摘要压缩历史（`HARNESS_LOCAL_LLM_COMPACT=off` 可保持确定性摘要）：`obs:stepN` 引用会保留，工具输出作为数据传入，模型失败会回退到确定性摘要；被拒绝、失败和已执行动作的事实仍由内核自己追加。模型看到的是每段长输出的“显著摘录”（罕见行和故障词行，加上头尾），而不是前几百字节，所以埋在日志深处的关键行也能到达模型。

</details>

<details>
<summary>发布与安装包</summary>

推送 `v*` 标签会发布三平台的命令行二进制和桌面应用（macOS `.dmg`/`.zip`、Linux `.tar.gz`、Windows `.zip`），并附 `SHA256SUMS.txt`。macOS 应用仅做了 ad-hoc 签名、未公证，Windows 版未签名，首次启动系统会要求确认。本地构建：`desktop/build.sh && desktop/package.sh`（`DESKTOP_VERSION=v1.2.3` 指定版本）。

</details>

## 事故演示

模拟的 checkout 错误率升高后，系统创建一个持久化 Work。R2 回滚需要审批，审批绑定计划的意图哈希。执行回滚后，Work 持续验证错误率，直到达到恢复条件才标记为成功。

<p align="center">
  <a href="docs/images/incident-work-demo.gif"><img src="docs/images/incident-work-demo.gif" alt="终端演示：告警创建 Work，系统拒绝错误哈希对应的审批，回滚获批后验证服务已恢复" width="900"></a>
</p>

在仓库根目录运行[离线模拟脚本](scripts/work/demo.sh)，需要 Go、Python 3 和 curl。脚本使用临时 SQLite 数据和内置模拟器，无需模型密钥或集群。GIF 缩短了等待验证的过程。

```bash
scripts/work/demo.sh
```

## 桌面客户端

[`desktop/`](desktop/README.zh-CN.md) 是 Wails 原生客户端。默认进入 **本地运行** 模式：应用会启动自带的 SQLite harness core，执行事件与运行状态在同一个 SQLite 事务中提交，不需要 Docker、PostgreSQL、NATS 或命令行。切换到 **团队服务** 即可连接共享 harness。会话、流式推理、工具调用卡片、对话内审批、审批收件箱，以及模型 / MCP / HTTP 工具 / 技能管理在两种模式下一致；本地模式实现了同一套 `/api/extensions`、命令、checkpoint/fork、memory、graph 和评测 API。命令带版本校验并支持跨重启幂等，取消 flow 会级联到子 Run，压缩摘要、记忆命中、checkpoint 和步骤输出修订都持久化在本地存储中。

### 界面截图

以下截图来自本地运行模式的内置规则策略，界面为中文。工作日志、工具调用和排查假设见[诊断截图](docs/images/desktop-diagnosis.zh-CN.png)。

<table>
<tr>
<td width="50%" valign="top"><img src="docs/images/desktop-approval.zh-CN.png" alt="对话内审批"><br><b>对话内审批</b> — 带副作用的生成计划等待审核：风险等级、计划哈希、过期时间和操作哈希</td>
<td width="50%" valign="top"><img src="docs/images/desktop-inbox.zh-CN.png" alt="审批收件箱"><br><b>审批收件箱</b> — 汇总所有对话中待处理的审批，带角标和系统通知</td>
</tr>
<tr>
<td width="50%" valign="top"><img src="docs/images/desktop-gallery.zh-CN.png" alt="广场"><br><b>广场</b> — 常用 SRE 技能（延迟、错误突增、依赖、发布检查等），一键添加</td>
<td width="50%" valign="top"><img src="docs/images/desktop-graph.zh-CN.png" alt="图谱"><br><b>图谱</b> — 检索 Run、步骤、工具、记忆和服务之间的关联</td>
</tr>
</table>

### 回答卡片

在两种模式下，最终回答都以卡片形式展示，不再是一段纯文本：

- **Markdown**：支持标题、列表、代码块、GFM 表格、数学公式（KaTeX）和 mermaid 图。原始 HTML 不会被渲染，而是按文本显示。链接通过 `OpenURL` 在系统浏览器中打开，只接受 `http`、`https` 和 `mailto`；`javascript:`、`file:` 等其他协议不会生成链接，也不会被打开。指向文件（`.pdf`、`.csv`、`.json` 等）的链接带类型标记。
- **结构化附件**：`submit_conclusion` 新增可选的 `attachments` 列表，每项为 `{type: table|image|link|file, title, caption, url | ref, mime_type, columns, rows}`。内核先校验，再把它写入 run 结果（`result.attachments`）：URL 必须是不带凭据的绝对 `http(s)` 地址；`ref` 必须指向同一租户已外存的工具输出（`obs:step<N>` 会解析成对应的 handle）；文本和表格有上限（最多 12 个附件，表格最多 20 列 × 200 行），不符合要求的一律丢弃。不带附件的结论和以前完全一样。
- **客户端渲染**：表格显示为可滚动的卡片，带“复制为 CSV”按钮。URL 图片懒加载，不发送 Referer；存储的图片只支持 PNG、JPEG、GIF、WebP（不支持 SVG），由 Go 端拉取后内联显示。链接显示为带主机名的卡片；文件显示为带文件名、类型和大小的卡片，URL 文件可以“打开”，存储的输出可以“下载”（通过保存对话框）。WebView 不会接触 API token。导出的对话也包含附件。
- **API 使用方**：附件可以从 `GET /api/runs/{id}`（`result.attachments`）和会话消息中拿到（助手消息的内容就是结果 artifact）。`GET /api/runs/{id}/attachments/{index}`（viewer）提供该 run 结果里存储的附件：只提供内核接受过的 ref，大小不超过 32 MiB，带 `nosniff` 和 sandbox CSP；除可内联显示的位图外，一律作为下载返回。

## 核心优势

- **长期目标，而不是长期会话**：Work 是独立的长期目标聚合，身份、Generation、阶段、预算和唤醒条件全部持久化；等待期间不占用 Worker，也不消耗模型 Token。
- **一个内核，统一可靠语义**：Run／Step／Attempt 共享 Claim、Lease、Fence、Checkpoint、Outbox、预算和恢复机制，Work 编排与插件不另建私有执行内核。
- **安全高于自治**：统一 `PolicyDecision` 覆盖 Tool、MCP、Sandbox、Artifact、Memory 与 Model Egress；生产 Action 绑定意图哈希、目标版本、资源锁和审批，未知效果进入 Inspect／Reconcile，而非盲目重试。
- **证据、裁决与效果彼此独立**：Evidence 记录观察，DecisionVerdict 统一裁决，Outcome 验证实际效果；工具返回成功不等于业务恢复，多 Agent 投票不能替代有效证据。
- **数据库权威，事件可靠恢复**：在线状态、领域事件和 Outbox 同事务提交，JetStream／MQ 只负责加速；持久 Cursor、来源对账和轮询 Reconciler 共同覆盖断线、重投与丢失场景。
- **记忆受治理，不污染权威事实**：Memory 具有来源、版本、ACL、有效期、验证状态和冲突关系；历史经验只生成候选计划，执行前重新检查当前 World、Policy 和 Approval。
- **Local 与 Team 同构**：SQLite 单机与 PostgreSQL 团队部署共享状态转换、幂等、安全和恢复契约，同一份领域逻辑服务桌面、CLI、Web 与 SDK。
- **模块化单体，按能力扩展**：清晰的状态所有权配合可替换插件，在不引入分布式调度复杂度的同时获得独立扩缩容、最小权限和版本兼容能力。
- **质量可以量化，演进可以灰度**：统一 Trace 串联 Event → Work → Run → Action → Outcome；数据集、只读回放、非劣性门禁、人工审批、金丝雀和自动回滚形成治理闭环。

## 核心能力

| 领域 | 能力 |
|---|---|
| **长期自治** | 持久 Work、Work Graph、Generation、Replan、Timer／Event／Approval 唤醒、长期预算与机器 Outcome |
| **持久执行** | Run／Step／Attempt 状态机，租约与 Fence Token，Checkpoint 恢复，副作用账本与幂等提交 |
| **安全执行** | R0–R3 风险分级、统一安全决策、Change Window、Canary、动态撤权、目标前置条件与资源锁 |
| **证据与裁决** | Canonical Reference Resolver、信任／质量／关系／独立性正交评估、统一 DecisionVerdict 与只读重放 |
| **认知与编排** | 自动 Planner、ReAct、Flow DSL、并行子 Run、多 Agent 只读协作、条件／循环／审批／人工输入 |
| **模型网关** | Alias 路由、熔断、预算、并发准入、安全 Fallback；支持 Claude、OpenAI 兼容与 Gemini |
| **上下文与工具** | Prompt Manifest、确定性压缩、MCP／HTTP／Kubernetes／Prometheus／沙箱，所有外部内容按不可信数据处理 |
| **记忆治理** | 全文＋向量＋依赖图召回，七态生命周期、机器验证与人工审批、ACL、冲突撤销与 Embedding 版本隔离 |
| **事件与恢复** | Durable Inbox、Transactional Outbox、Work Push、持久 Cursor、来源对账、SSE 断线续传与只读 Replay |
| **插件体系** | Capability Descriptor、语义版本兼容、权限与数据级别声明、资源预算、健康检查和统一 Host 生命周期 |
| **评估与演进** | 真实 Run 数据集、离线回放、推理质量评分、非劣性门禁、金丝雀与自动回滚 |
| **客户端** | Session／Turn／Branch、流式输出、对话内审批、结构化附件；Desktop、CLI、Web 与 Go SDK 共享领域语义 |

## 架构

```text
CLI / Desktop / Web / Go SDK
              │ REST + SSE + Versioned Protocol
              ▼
┌──────────────────── 长期 Work 控制面 ────────────────────┐
│ Work Service · Template Catalog · Work Graph · Generation │
│ Orchestrator · Replan · Wakeup · Reconciler · Outcome     │
└──────────────────────────┬───────────────────────────────┘
                           │ Start / Resume / Cancel
                           ▼
┌──────────────────── 统一 Durable Kernel ─────────────────┐
│ Run / Step / Attempt · Claim / Lease / Fence              │
│ Checkpoint / Recovery · Budget · Idempotency · Outbox     │
└──────────────────────────┬───────────────────────────────┘
                           │
             ┌─────────────┴──────────────┐
             ▼                            ▼
┌────────── Cognitive Runtime ──────────┐  ┌──────── Safety Executor ────────┐
│ Context · Planner · Model Gateway     │  │ Policy · Approval · Action Hash │
│ Multi-Agent · Tools · MCP · Memory    │  │ Resource Lock · Inspect · Effect │
└──────────────────┬────────────────────┘  └────────────────┬────────────────┘
                   └────────────────────┬───────────────────┘
                                        ▼
                    Evidence → DecisionVerdict → Outcome
                                        │
              SQLite / PostgreSQL · Artifact Store · Event Log
              Transactional Outbox → Optional JetStream / MQ
```

### 架构设计原则

- **状态所有权唯一**：Work Service／Orchestrator 拥有长期目标，Durable Kernel 拥有 Run／Step／Attempt，Action Runtime 拥有生产副作用，Evidence Adjudicator 拥有裁决，Outcome Evaluator 拥有实际效果判定。
- **短事务领取，带 Fence 提交**：执行在事务外进行，提交重新校验租约与 Fence；失效 Worker 和迟到结果无法覆盖新状态。
- **在线状态与事件日志分离**：SQLite／PostgreSQL 保存权威聚合与账本，Event Log 承担审计、时间线、因果追踪和受控投影，MQ 不直接修改业务状态。
- **统一安全控制面**：Tool、MCP、Sandbox、Artifact、Memory 与 Model Egress 使用同一决策契约；副作用提交在数据库事务内重验审计、审批和撤权。`HARNESS_SECURITY_MODE` 支持 `legacy`、`shadow`、`enforce`。
- **模块化 Go Monolith**：内核只依赖接口，不 import PostgreSQL、NATS 或模型 SDK；部署可以按 API、Worker、Scheduler 拆分，领域语义与状态所有权保持不变。
- **回放零生产副作用**：Workbench 使用隔离存储与模拟执行器，Eval 使用独立 Artifact 输出；统一 Guard 只允许注册的只读投影，生产副作用返回 `replay_read_only`。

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

节点类型：`agent` / `tool` / `subflow` / `parallel` / `join` / `approval` / `input` / `loop` / `end`。`GET /api/runs/{id}/flow` 返回节点和子 Run 状态；`provide_input` 命令用于回答 `input` 节点。内置示例：`sre-diagnosis@8`（并行诊断 + 审批）与 `@9`（人工输入 + 子流程）。

### 自动生成计划

桌面端不需要手动选择 Profile。自动会话以一个持久的 **plan step** 启动：Planner LLM 通过 `submit_flow` 提交 flow DSL，服务端用 `flow.Compile` 校验、做静态安全与预算分析、按错误自动修复，并把计划固定为 artifact。含副作用或 R2/R3 工具的生成计划会先进入 **plan review** 审批步骤，审批绑定 plan hash；图、输入或工具集变化都会让审批失效。审批通过后才追加 flow step 并执行。模型无法生成合法计划时，回退到配置的 runbook（默认 `sre-diagnosis@8`）或 ReAct。运行中展示生成计划、节点和子 Run 状态，并内联处理计划审批、flow 审批与 `input` 输入门。

Planner 把自己的输入也视为不可信：目标、会话历史、capability 描述以及失败尝试的节点输出都包在 `<<<DATA>>>` 边界内，并中和聊天模板控制符；工具描述来自插件和租户 MCP，看起来像注入指令的描述会同时从 prompt 和工具 schema 中移除。只要发现可疑输入，就记录在计划上，并强制生成的 flow 走计划审批，即使 `HARNESS_PLAN_APPROVAL=never`。生成的 flow 失败时不会立刻让 Run 失败：最多 `HARNESS_PLAN_MAX_REPLANS` 次，Planner 会拿到失败原因、已执行节点和已完成的副作用重新规划，新计划作为新的 flow generation 执行（全新状态与子 Run；失败的 generation 保留用于审计；plan hash 绑定 generation，旧审批不能复用）。

计划会从历史 Run 中改进。一个在模型生成的 flow 上成功完成的 Run（非 fallback、无注入标记、未被拒绝、无争议、反馈未标错）会被提炼为 *plan exemplar* 记忆（按服务作用域、按内容去重），走正常的记忆生命周期；Planner 会以不可信数据的形式看到与目标和服务最相近的 APPROVED exemplar 与推理模式。每个 Run 记录计划指标（修复、fallback、重规划、审批请求/拒绝、注入、缓存命中），金丝雀和候选门禁会对比 fallback、修复、重规划、拒绝、成功和注入率。路由依次看 hint、请求的模式、点名的动作、正则列表，最后是分类器（默认对标注样例目标做 n-gram kNN，也可接 embedding 分类器；设置 `ClassifierFirst` 可让分类器先于正则）。每个生成或 fallback 的 flow 在审批前都会用模拟成功的子任务做 dry run：默认路径在自身限制内走不完的 flow 会被修复，未经审批就到达的副作用节点会被标出。计划审批附带可读摘要、有序步骤、风险、dry-run 路径，以及与上一 generation（重规划）或 fallback runbook 的 diff。未固定工具的 agent 节点会被固定到只读工具，不再一律按最高风险估计。Token 估算使用典型输出量，同时给出最坏情况。没有重规划和注入标记的计划按租户与输入缓存，命中后会针对当前工具目录重新校验。Profile 的 `planner` 段可以按租户收紧（不能放宽）这些设置：模型别名或模型阶梯、审批模式、节点/调用/Token/修复/重规划上限，以及按服务或目标正则匹配的 fallback 规则。

## Agent 运行时

单次 Agent 运行如何保持有界、高效、受控。

### Agent 循环防护

- **Run 预算**：每个推理步之前 kernel 读取本 Run 的模型用量。达到 `HARNESS_RUN_MAX_COST_USD` / `HARNESS_RUN_MAX_TOKENS`（或 profile 更严格的 `run_limits.max_cost_usd` / `max_tokens`）的 80% 时，模型会收到 `[kernel notice]` 和"立即结论"指令；用满时 kernel 自己写最终答复（结果中带 `stopped`：截至当时的假设和最近的工具结果，标记为 UNVERIFIED）并跳过复核，循环中的 Run 不会超支。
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
- **只读调用提前执行**（`HARNESS_SPECULATIVE_TOOLS`）：模型流中每个工具调用一完成，若它可见、只读、无需审批且不是重复调用，就立即开始执行；执行同一调用（版本、风险、参数都相同）的工具步直接取用结果。未被使用的结果两分钟后过期；有副作用的调用从不提前执行。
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
- **触发方式。** `POST /api/memory/curation/run`（operator）、`harness memory curate`、桌面端**记忆 → 智能体学到的 → 立即检查记忆**；本地模式下，启动 1 分钟后检查一次，之后每隔 `HARNESS_CURATE_INTERVAL`（默认 24h，`off` 关闭）。团队服务端没有按租户的调度器，按需运行。建议存放在 `memory_curation_proposals`（迁移 0032，行级安全；本地存储里是 JSON 对象）。

### 记忆检索

固定记忆和历史 `harness.memory_search` 结果在进入模型上下文前重新检查租户、ACL、当前版本、生命周期、有效期、环境和数据级别；个人固定记忆还必须属于发起 Run 的用户。原始 Artifact 保留为不可变审计记录，历史摘要与笔记始终作为不可信上下文；当前 Work、Evidence、DecisionVerdict 和 Outcome 继续承担权威事实语义。

- **历史运行搜索**：`harness.run_search`（R0，`query`，可选 `service`、`status`、`limit` ≤ 10）搜索已结束的运行——当时的问题、结论和假设——这样即使没人把某次排查提升为记忆，智能体也能找到它是怎么结束的。可见范围是调用者自己的对话和非用户发起的运行（触发器、定时、Work），看不到其他用户的对话，跳过 flow 的子运行和调用方自己，会脱敏，并标注为“历史”而非证据。它扫描最近的已结束运行（默认 300 条、6 秒预算），文本带缓存，被截断时会明确说明；数据库全文索引可以去掉这个上限。

- **运行中检索**：第一个推理步看到的是按目标检索出的记忆。`harness.memory_search`（R0，参数 `query`，可选 `service`、`top_k` ≤ 10）用 agent 之后掌握的信息（假设、报错信息、组件）走同一条检索流水线（硬过滤、全文/向量/依赖图三路召回、RRF、信任与 profile 排除、冲突消解）。结果作为“需验证的过往经验”返回，带 `memory:<id>@<v>` ref；这些 ref 可被引用，并作为记忆证据交给独立验证器。工具可见时，停滞提示会建议检索记忆。
- **模型 embedding**：`http` embedder 调用任意 OpenAI 兼容的 `/embeddings` 接口（`base_url`、`model`、`api_key_env`、`dimensions`、`timeout`），带小型查询缓存；调用失败时检索跳过向量分支。向量身份是完整的 `(model, version, dimensions)` 描述符，不同描述符不比较、不去重；切换后由 consolidator 的 indexer（`index`，默认开启；`index_batch`，默认 50）按批重建，APPROVED 优先。
- **上下文边界**：所有固定 Memory（包括个人偏好与 Plan）的标题和正文都放入独立 `<<<DATA>>>` 不可信边界；伪造结束标记和聊天模板控制符会被中和，注入迹象写入 PromptManifest。清单同时记录状态、数据分级、环境、适用条件、验证引用和 Embedding 描述符，但不包含 ACL 主体。
- **中日韩文本**：分词把 CJK 连续字符切成重叠的二字组，全文检索（Postgres 写入 `search_terms` 并纳入 `search_tsv`）、本地存储的匹配和哈希 embedder（`hash-uni-bigram-v2`）都能在不依赖分词器的情况下命中 CJK 片段。migration 0018 之前写入的记忆由 indexer 补齐检索词。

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
- 溯源图里，run、step、thought 节点带有其运行发起者（迁移 0033），只对共享运行和调用者自己的运行显示；无法识别归属的节点会被隐藏，其他用户的个人记忆标题及其 shard 也一样。
- Work 以及 world/事件接口按设计是共享的（受角色约束、全租户可见），并且没有任何路由能把一个已有的私人对话运行关联进 Work。
- 创建接口的幂等键只对调用者本人有效。
- 本地单用户运行时不受影响（它的 token 是管理员）。

## 部署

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
| `HARNESS_DATABASE_URL` | 必填 |
| `HARNESS_NATS_URL` | 多进程唤醒与事件分发 |
| `HARNESS_CONFIG` | 插件配置文件（YAML/JSON） |
| `HARNESS_AUTH_MODE` | `dev` / `token` / `oidc` |
| `HARNESS_OIDC_ISSUER` / `_AUDIENCE` | OIDC issuer 与 access token audience |
| `HARNESS_OIDC_CLIENT_ID` / `_SCOPES` | 桌面 SSO 的 public client 与 scope（空格或逗号分隔） |
| `HARNESS_SSE_MODE` | `push`（默认）/ `poll` |
| `HARNESS_MODEL_DAILY_BUDGET_USD` | 每租户日预算 |
| `HARNESS_REQUIRE_DISTINCT_APPROVER` | 审批人不能是发起人 |
| `HARNESS_AUTO_PROFILE` / `_VERSION` | 自动会话的运行 Profile，默认 `sre-diagnosis` / `10` |
| `HARNESS_PLANNER_MODEL_ALIAS` / `_EFFORT` | Planner 使用的模型与 effort |
| `HARNESS_PLANNER_FALLBACK_PROFILE` / `_VERSION` | Planner 失败时回退的 flow Profile，默认 `sre-diagnosis` / `8` |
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
| `HARNESS_SPECULATIVE_TOOLS` | 模型仍在流式输出时提前执行允许的只读调用，工具步直接复用结果（默认 `false`） |
| `HARNESS_LEASE_SAFETY_MARGIN` | worker 在心跳间隔之外，再从租约中扣除的时钟漂移余量；按这个保守估计租约耗尽后即停止执行，也绝不派发副作用（默认 `2s`） |
| `HARNESS_COMMIT_RETRY_BUDGET` | 步骤提交失败后、在保持租约的同时重试的时长（默认 `30s`；负数只试一次）。结果不明的提交由带 Fence 的 attempt 行判定是否已落库 |
| `HARNESS_DB_LOCK_TIMEOUT` / `HARNESS_DB_STATEMENT_TIMEOUT` / `HARNESS_DB_TX_RETRIES` | 内核事务（领取、提交、副作用账本、租约恢复）的单事务锁等待与语句超时（默认 `2s` / `10s`），以及在 PostgreSQL 保证已回滚的失败（序列化冲突、死锁、锁超时）后的重跑次数（默认 3） |
| `HARNESS_DB_IDLE_TX_TIMEOUT` | 连接池每个连接的 `idle_in_transaction_session_timeout`（默认 `1m`；`0` 关闭） |
| `HARNESS_SHORT_TERM_MESSAGES` | 原样保留的历史对话消息数（默认 12；更早的消息压缩为摘要；负数全部保留） |
| `HARNESS_EMBEDDING_BASE_URL` / `_MODEL` / `_DIMENSIONS` / `_API_KEY_ENV` | 桌面运行时：使用 OpenAI 兼容的 embeddings 接口替代哈希 embedder；密钥从 `_API_KEY_ENV` 指定的变量读取（默认 `HARNESS_EMBEDDING_API_KEY`）。服务端在 `HARNESS_CONFIG` 中配置 `embedder: {name: http, …}` |

生成计划会发出 `plan.generated`、`plan.validation_failed`、`plan.repaired`、`plan.fallback`、`plan.approval_requested`、`plan.approved`、`plan.rejected`、`plan.executed`、`plan.injection_suspected`、`plan.replan_requested`、`plan.replanned` 事件。Planner 指标在 `/metrics`：`harness_plan_total`、`harness_plan_duration_seconds`、`harness_plan_repairs_total`、`harness_plan_validation_failures_total`、`harness_plan_fallback_total`。

计划数据集会记录 plan artifact、分析结果、flow 状态、审批、结果、耗时与成本。`POST /api/eval/datasets/{id}/plan-cases` 录入已结束的 Run，`POST /api/eval/plan-runs` 离线回放冻结的数据集，并按变体（`react`、`fallback_flow`、`generated_flow`、`profile_flow`）汇总成功率、安全性、回放完成率、步数、耗时与成本。

其余配置见 `deploy/harness.example.yaml`。

## API

所有业务接口统一使用无代次的 `/api` 根路径，客户端只配置服务 Base URL；`GET /api/service` 返回整包 Release Version 与 Build Revision。`POST /api/runs`、`GET /api/runs/{id}/events/stream`（SSE）、`POST /api/runs/{id}/commands`（审批 / 暂停 / 取消）、`/api/sessions…`、`/api/memories…`、`/api/eval…`、`/api/evolution…`、`/api/extensions…`、`/api/triggers…`、`/api/reasoning…`、`GET /api/runs/{id}/attachments/{index}`、`/healthz`、`/metrics`。

## 测试

```bash
HARNESS_PG_TEST_URL=postgres://localhost/harness_test go test -race ./...
harness work-bench run bench/cases
```

CI 门禁（RFC §24.3）围绕正确性、兼容性、故障恢复和性能预算组织：

- **gofmt、go vet**（包括 `-tags=integration`）。
- **单元测试**：SQLite 与 PostgreSQL，普通模式和 `-race` 各跑一遍。
- **迁移只能追加**：`migrations/checksums.sha256` 固定每个已发布迁移的校验和。新增迁移后执行 `go test ./migrations -run AppendOnly -update-checksums` 记录；修改已记录的迁移会让构建失败。
- **升级兼容**：`TestUpgradeKeepsOldRecordsReadable` 在旧 schema（v1.0、最后一个 v1、早期 v2）写入记录，升级到最新后用当前代码读回。
- **故障注入**（`go test -tags=integration ./internal/orchestration -run Fault`）：三个副本同时处理同一批 Work，期间随机崩溃、提交成功但返回错误、执行器在生效前或生效后超时。门禁要求：每个副作用最多下发、生效一次；需要审批的动作不会在无审批时下发；每个 SUCCEEDED 的 Work 都有 SATISFIED 结果；其余 Work 只能因“副作用未知”停在 BLOCKED 等人处理。日志会打印随机种子，设置 `HARNESS_CHAOS_SEED` 可复现。
- **基准与压测**：先跑 bench 用例，再跑 `harness work-bench load`，输出 Work 创建、事件关联、唤醒延迟（Work 到期到被 orchestrator 开始处理）和世界快照的 p50/p95/p99 与吞吐，超出 `-budget` 文件中的预算即失败：

```bash
harness work-bench load -budget bench/load-budget.json            # 临时 SQLite
HARNESS_DATABASE_URL=postgres://localhost/scratch harness work-bench load -store postgres -works 2000 -events 20000
```

`-store postgres` 请指向已迁移的临时库：压测会以租户 `load` 写入 Work、事件和事实。

未设置数据库时，数据库相关测试自动跳过。真实模型 tool-call 探针会调用实际 Provider，并在模型没有返回合法 `submit_flow` 计划时以非零退出：

```bash
ANTHROPIC_API_KEY=sk-ant-... go run ./cmd/plancheck -goal "审批后重启 checkout"
```

## 生产部署基线

- **存储拓扑**：Local 使用 SQLite 与本地 Artifact；Team 使用 PostgreSQL、S3／MinIO 和 NATS JetStream，按 API、Worker、Scheduler 角色拆分进程并共享同一领域契约。
- **Artifact 保留**：受管保留统一检查业务引用、`retain_until` 和 legal hold，并通过可恢复租约清理；相同前缀的外部 bucket lifecycle 自动到期保持关闭，由数据库引用与保留策略统一决定删除。
- **数据迁移**：采用 Expand → Migrate → Verify → Contract，迁移前备份数据库并停止写入与 Artifact 清理器；Memory 治理使用 PostgreSQL 0037 和 LocalStore schema v3，在同一版本二进制下完成升级与校验。
- **插件治理**：配置在启动时加载，配置变更通过滚动重启应用；可观测数据源使用带版本的目录并支持 API 在线变更与回滚。Descriptor、健康检查、任务监管、公平并发和 Drain／Stop 由 Host 统一管理。
- **评估隔离**：离线评估使用独立内存账本，与生产租户预算隔离；计划回放使用录制节点结果驱动 Flow 状态机，并对有限循环执行编译与安全检查。
- **安全发布**：通过部署层级、只读调查、Shadow、DryRun、审批、限定 Scope 和金丝雀逐步扩大自动化范围；回滚切换启用路径并保留已提交事实与兼容读取能力。


## 生产控制平面

Work 引擎与 Action Runtime 默认启用，事件 Shadow 模式默认关闭。Work 引擎在可恢复的 run 内核之上运行长生命周期目标；`HARNESS_WORK_ENGINE_ENABLED=false` 可用于回滚，关闭时下面的能力都不会运行，run API 保持不变。`HARNESS_EVENT_SHADOW_MODE=true` 可显式切回只记录路由、不创建 Work 的灰度路径。`HARNESS_ACTIONS_ENABLED` 控制 Action Runtime。生产真实派发仍必须通过治理门、策略、审批、目标校验、白名单与范围检查。本节列出生产使用所提供的能力。

- **部署门禁。** `HARNESS_DEPLOYMENT_TIER=local|staging|production`。`harness validate-config --tier production` 不连接任何外部系统，只按层级评估各开关，并推导出发布阶段（G0 旧路径、G1 影子、G2 只读、G3 演练、G4 受限生产、G5 范围内自动化）。生产部署缺少任一保护（自定义策略、审计汇、已知目标与不同审批人检查、动作白名单与范围、健康的必需数据源）时会被拒绝启动，或以*调查模式*运行（动作被保留）。`harness doctor` 检查运行中的部署；`harness release-gate` 对比两份证明；`GET /api/governance/attestation` 返回当前证明，其中的整包 `release_version` 与 `GET /api/service` 一致。
- **集群级准入。** 模型 run 预算是事务化预约，多个副本不会超配；预约带 fence、按阶段幂等，并会被回收（run 仍在进行时续期而不是释放）。支持租户加权公平、优先级老化、为紧急止损保留容量、准入期限，以及对 batch 队列的过载拒绝。run 终态事件会立即唤醒所属 Work；轮询和 reconciler 仍是兜底。
- **可观测查询代理（Query Broker）。** 按租户隔离的数据源目录（地址与凭据只是运维配置的引用）；Prometheus/VictoriaMetrics/Mimir、Loki、Tempo、Jaeger 与变更账本 provider；范围与预算检查、熔断、缓存、脱敏、提示注入标记、制品存储和审计。结果状态为 `ok|partial|empty|stale|unavailable|unauthorized|denied`，只有完整的证据包才能支撑“健康”的结论。语义工具：`sre.service_health`、`sre.latency_diagnose`、`sre.error_diagnose`、`sre.dependency_health`、`sre.gpu_health`、`sre.inference_health`、`sre.change_correlation`。
- **动作安全。** 资源身份（别名共享同一把锁，重建的资源使旧审批失效）、descriptor 契约哈希、未知效果会阻断对同一目标的后续写入、演练 / 白名单 / 范围 / 严格预授权、带事件号并需第二人复核的 break-glass，以及用于执行器契约的 `actiontest.Certify`。
- **生产升级。** 应用 0039 至 0041 前，先在提供方暂停所有旧副本的写权限，并暂停旧 Worker／Scheduler 的自动结案及 Work 变更入口。等待在途动作提交结果，保留无法确认的动作并交给新版本对账。迁移后用同一版本启动 API、Worker、Scheduler，保持只读，核对 schema、策略和隔离资源上的预生产验证，再为符合上线路径的新实例恢复写权限。回滚版本前重复相同的写入隔离。
- **World 质量。** 采集器健康、来源权威度与冲突检测对生产动作失败关闭；过期事实被保留，不会被删除。
- **Work 图。** 受父 Work 权限上限约束的子 Work、带原子环检测的依赖边、`children` 阶段、取消级联；按证据账本校验的结构化 agent Finding（看独立证据，不按多数票）；Runbook 注册表、由复盘生成的 Improvement Work 和意图路由。
- **事件与协议。** 带版本的事件信封、签名来源、迟到事件处理、可追溯的关联决策与基于拓扑的线索。稳定的事件契约（`?protocol=1`）、统一的 `/api/works/{id}/view`，以及支持断线续传 `Subscribe` 的 Go SDK。事件、分页和快照声明 schema、contract 与 minimum reader 版本；新 SDK 兼容旧 v1 格式，但遇到不兼容版本、损坏帧或序号缺口会停止读取并保留最后有效 Cursor。终态订阅会读取至所捕获快照的 `LastSeq` 后才结束；此边界之后新增的审计事件需要再次订阅。服务按整包发布和升级，调用方不通过 URL 选择能力代次。Run 事件中继逐条持久化成功前缀，Cursor 在行锁后复核租约且不可倒退；接收器每次重试前续租，外部投递仍为至少一次语义。
- **持久恢复与分发。** Go Work SDK、CLI、Desktop 及其 Web 界面按服务器、租户、主体、流和资源持久化 Cursor，事件处理提交后才推进，并拒绝序号倒退或同序号事件冲突。Work Outbox 与状态变更同事务提交，独立 Publisher 通过消息代理分发唤醒并支持失败退避，轮询继续兜底。可选来源对账扩展使用带 fencing token 的数据库 Checkpoint、心跳和过期接管，补回事件复用统一 Ingestor 去重与关联；部分页失败不会推进游标。
- **AI 基础设施。** 基于 UUID 的 GPU 身份（换卡与 MIG 变化）、ECC/NVLink/PCIe 信号、TPOT/E2E/缓存/prefill/decode 信号、prefill/decode 诊断、带守卫的 `serving.scale_prefill|decode`、成本模型，以及 S3/MinIO 制品存储。
- **规则即代码。** `monitoring.rule_validate`、`monitoring.rule_propose`（R0）和 `monitoring.apply_via_gitops`（R2，仅通过 pull request）。

数据库变更是面向 PostgreSQL 与 SQLite 的追加式迁移。CI、确定性 bench 用例和负载预算位于 `.github/workflows` 与 `bench/`。
