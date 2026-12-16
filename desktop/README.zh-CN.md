# SRE Harness 桌面客户端

[English](README.md) | 中文

SRE Harness 基于 [Wails v2](https://wails.io) 和系统 WebView。桌面应用内置 SQLite 运行时，也可以使用团队服务端的账号和角色。

<p align="center"><img src="../docs/images/desktop-workspace.zh-CN.png" alt="SRE Harness 工作台，包含排查模板、输入框和会话导航" width="860"></p>

## 工作台

- 在首页粘贴日志，再选择服务异常、GPU 推理、Kubernetes 或生产变更模板。模板会追加到草稿，按 Enter 才会发送。用 Shift+Enter 换行，输入 `/` 查看技能和工具。
- 点击输入框下方的盾牌选择工具审批模式。默认「帮我批准」自动执行常规只读查询，变更、联网检索、沙箱代码、外部连接器和低信任工具需要批准。「请求批准」在每次工具调用前等待批准。「完全访问权限」需二次确认，允许直接使用服务端已放行的工具，仍遵守强制审批、文件和网络限制。
- 模式只影响当前对话之后发出的消息。切换对话或重启应用后恢复默认，已提交的请求不受影响。在「设置 → 账号 → 查看生效权限」查看账号角色、资源范围和工具策略。旧版服务端仅显示「服务端策略」。
- 用 ⌘K 或 Ctrl+K 回到新对话。会话顶部可切换对话和执行轨迹，点击工具步骤可查看对应的执行状态和输入输出。
- 在左侧打开任务中心、审批收件箱、技能与工具或记忆库。当前连接和主题开关位于右上角，左下角可进入账号、语言、模型、网络和治理设置。可用操作取决于服务端角色。
- 添加 MCP 服务、编辑 HTTP 工具或技能、查看插件清单、画廊及关系图仍使用经典界面。退出应用后，可以直接用下方命令启动同一个 macOS 应用包。下次普通启动会恢复新版。

```bash
DESKTOP_UI=legacy "build/bin/SRE Harness.app/Contents/MacOS/sre-harness-desktop"
```

<details>
<summary>经典界面功能说明</summary>

- **对话列表**（侧边栏）：按最近使用排序，Agent 工作中的对话会显示圆点。**New chat** 用第一条消息新建对话，也可以点建议开头。搜索框按标题筛选对话，**Archived** 切换到已归档的对话。每个对话的 ⋯ 菜单（对话标题栏里也有）可以**重命名**、**归档**/取消归档、**导出为 Markdown**（逐轮导出问题、工具调用和结论）以及**删除**。点击标题栏中的对话标题也可以直接重命名。
- **回复**：你发出的每条消息是一个轮次，Agent 用一个 Run 来回答。每条回复包含：
  - **工作过程**：进行中时展开，完成后折叠成 "Worked for 9s · 2 tool calls"，内容有：
    - 记忆检索；
    - 推理摘要，思考时流式显示模型输出；
    - 工具调用（名称、参数、状态），点开可以看输出；
  - **结论**（简单 Markdown）和带状态与置信度的**假设**；
  - Run 编号、模型调用次数和 Token 数。
- **对话内审批**：工具需要审批时，卡片上显示风险等级、目标、过期时间和 action hash，可以**批准**或**拒绝**（拒绝时可填原因）。
- **审批收件箱**：侧边栏的 **Approvals** 汇总租户内所有对话中待处理的审批，并显示数量角标。可以在收件箱里直接批准或拒绝，也可以跳转到对应对话。客户端每隔几秒检查一次，每出现一条新审批就发送一条 macOS 系统通知，点击通知会打开收件箱。首次使用时 macOS 会请求通知权限。
- **输入框**：Enter 发送，Shift+Enter 换行；输入法确认候选词时按的 Enter 不会发送。Agent 工作时：
  - 新消息会排队，依次执行；
  - ■ 停止当前回复；
  - 回复下方可以**暂停**和**恢复**。

  输入 `/` 会弹出选择器，列出技能和工具：选技能会插入 `/<技能名>`，在本对话中启用一个 manual 技能；选工具会插入 `use <工具名> {…}`，参数按工具的 Schema 预先填好骨架。↑/↓ 切换，Enter 或 Tab 选中，Esc 关闭。
- **Customize**：租户的运行时扩展，分五个标签页。
  - **Model**：配置租户使用的模型，可选 Anthropic（选择模型和 effort）或 OpenAI 兼容端点（填写 Base URL 和模型名）。保存前可以点 **Test** 发一条简短请求测试连通性。页面顶部显示新 Run 实际使用的模型。配置模型后，由 Agent 自行选择要调用的工具。
  - **MCP servers**：填写 URL 和请求头后点 *Connect & list tools*，勾选允许 Agent 调用的工具，并为每个工具设置风险等级（R0–R3）和可选的目标参数。
  - **HTTP tools**：配置端点、方法、风险等级和输入 Schema。
  - **Skills**：Markdown 格式的操作手册，注入系统提示词。有两种模式：*always* 对每个 Run 生效；*manual* 只在提到 `/<名称>` 的对话中生效。
  - **Tools**：列出 Run 可用的全部工具，包括来源、风险等级以及默认 Profile 是否允许。

  查看需要 viewer 角色，修改需要 admin。请求头的值和 API Key 只写不读，留空即保留已保存的值。在对话里输入 `use <工具名> {json}` 可以让 Agent 调用指定工具。
- **插件**：服务端插件清单（需要 admin 角色）。

所有权限都由服务端校验。命令带上 Run 当前的 `expected_version`，界面过期时会得到 `409`，不会基于旧状态执行操作。

</details>

## 构建与运行

使用 Go 1.26+、Node.js 22 和 npm 10+ 构建。
- macOS：Xcode 命令行工具。
- Linux：`libgtk-3-dev`、`libwebkit2gtk-4.1-dev`。
- Windows：WebView2。

构建脚本使用锁文件安装前端依赖并启用 `nextui`。只构建经典界面可用 `DESKTOP_UI=legacy ./build.sh`，无需 Node.js。两种构建都无需 Wails CLI。

```bash
# 本地模式构建：打包 SQLite harness core。
./build.sh
./build.sh run
```

应用默认进入 **本地运行** 模式：

- 桌面进程启动自带的 SQLite harness core；
- UI 通过回环地址和每次启动随机生成的 Token 连接；
- 不需要 Docker、系统 PostgreSQL、NATS 或命令行；
- 数据保存在 `<用户配置目录>/sre-harness-desktop/local/`：
  ```text
  local/
    harness.db          SQLite 状态、事件及查询索引
    events/local/*.jsonl 保留的历史审计归档（如存在）
    artifacts/
    logs/
  ```
- 执行事件、状态和事件游标在同一个 SQLite 事务中提交。Schema v2 先生成数据库快照，再校验并导入旧 JSONL；损坏或缺失的历史会阻止升级。原归档保留不变，新事件仅写 SQLite。`RebuildEventIndex` 从 SQLite 事件重建查询索引，不再重放归档。旧二进制拒绝打开 v2；降级必须停止运行时，恢复升级前数据库及其原始归档，且会失去备份后的变更。
- 本机和团队模式共用 `/api/extensions`。本机模式下，模型和扩展配置保存在本地 SQLite。
- 本地模式支持完整命令：pause/resume/cancel、approve/reject、provide input、retry、resolve unknown、replace pending input、override result、inject evidence、migrate profile。需要版本校验的命令必须携带 `expected_version`；幂等键跨重启保留；被拒绝的命令不会留下部分状态；取消会级联到子 Run 和未决审批。
- 同样的状态能力离线可用：压缩摘要与 pinned 记忆命中会进入后续步骤，每个已提交步骤都会记录 checkpoint 并可 fork，步骤输出修订可查询，memory / graph / 评测 API 由本地存储直接提供。
- stdio MCP 默认关闭，需 `HARNESS_MCP_ALLOW_STDIO=true`；默认允许回环地址，额外网络用 `HARNESS_EXTENSIONS_ALLOW_NETWORKS`。

在左下角打开 **设置 → 账号 → 切换到远程服务**。支持 Bearer Token、SSO 和开发请求头（仅限本机开发）。切换成功后会停止本机运行时并重新加载工作区，请提前保存未发送的草稿。

## 浏览器预览

同一个二进制可以不开窗口，而是把界面提供给浏览器，方便调界面和自动化检查。只监听回环地址。

```bash
SRE_DESKTOP_PREVIEW=127.0.0.1:34115 "build/bin/SRE Harness.app/Contents/MacOS/sre-harness-desktop"
```

然后打开 http://127.0.0.1:34115/。

## 目录

| 路径 | 作用 |
|---|---|
| `main.go` | Wails 窗口与选项；设置了 `SRE_DESKTOP_PREVIEW` 时进入预览模式 |
| `app.go` | 绑定给界面的方法（`window.go.main.App.*`）：会话、对话记录、发送、Run 视图、命令、实时订阅；所有 HTTP 请求都在 Go 里发出 |
| `inbox.go` | 对话搜索、重命名、归档、删除和 Markdown 导出；审批收件箱和系统通知 |
| `harness/` | 无 UI 依赖的 `/api` 客户端：认证头、幂等键、错误解析、带续传的 SSE |
| `preview.go` | 浏览器预览桥（`/__call/<Method>`、`/__events`） |
| `frontend/src/` → `frontend/dist-next/` | 默认工作台，React + TypeScript，由 Vite 构建 |
| `frontend/dist/` | 经典界面，也用于不带 `nextui` 标签的 Go 构建 |

## 测试

```bash
(cd frontend && npm ci && npm test && npm run build)
go test ./...
go test -tags nextui ./...
```
