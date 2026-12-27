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
- 通过「技能与工具」添加 MCP 服务器、探测工具、配置 HTTP 工具及搜索服务，或从技能库安装手册。管理员可写入扩展，编辑时留空已有密钥以保留原值。团队管理员还可以查看插件清单。
- 在关系图中检索能力、服务、记忆和运行。管理员可维护声明的关系。在记忆库中管理个人偏好、审核机器验证过的记忆并处理清理建议。
- 在事故「概览」分别查看变更是否生效、服务恢复情况和根因裁决。「归因」列出服务端对每个动作的贡献评估。审批和人工确认未知结果受服务端权限约束。
- 在「证据」按来源、ID 或假设搜索。筛选「有反证」或「有证据缺口」后仍可对照两侧证据。注意区分观测区间、采集时间和有效期，证据状态以交接栏的服务端快照为准。
- 「时间线」按时间排列任务事件、动作下发和目标评估。可按类别筛选，或搜索 ID 和操作人。桌面端最多读取前 500 条事件和最近 100 次评估，历史不可用或达到上限时会提示。
- 在通用设置中调整系统通知、审批刷新间隔和透明度。在「关于与诊断」检查健康状态或导出诊断信息。

## 构建与运行

使用 Go 1.26+、Node.js 22 和 npm 10+ 构建。
- macOS：Xcode 命令行工具。
- Linux：`libgtk-3-dev`、`libwebkit2gtk-4.1-dev`。
- Windows：WebView2。

构建脚本使用锁文件安装前端依赖并生成工作台，不需要 Wails CLI。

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
| `frontend/src/` → `frontend/bundle/` | 默认工作台，React + TypeScript，由 Vite 构建 |

## 测试

```bash
(cd frontend && npm ci && npm test && npm run build)
go test ./...
```
