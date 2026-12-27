<p align="center"><img src="desktop/frontend/src/assets/logo.png" width="76" alt=""></p>

<h1 align="center">SreAgentHarness</h1>

<p align="center">
  <strong>用指标验证服务恢复的 SRE Agent 运行时</strong><br>
  从告警调查、变更审批到事故回放，用同一组恢复目标检验每次处置。
</p>

<p align="center">
  <a href="https://github.com/rainyZhou2/SreAgentHarness/actions/workflows/ci.yml"><img alt="CI · main" src="https://github.com/rainyZhou2/SreAgentHarness/actions/workflows/ci.yml/badge.svg?branch=main"></a>
  <a href="go.mod"><img alt="Go 1.26.12" src="https://img.shields.io/badge/Go-1.26.12-007D9C?logo=go&amp;logoColor=white"></a>
  <a href="docs/distribution.md"><img alt="Docker and Helm" src="https://img.shields.io/badge/Docker-Helm-2368b6?logo=docker&amp;logoColor=white"></a>
  <a href="desktop/README.zh-CN.md"><img alt="Desktop · Wails v2" src="https://img.shields.io/badge/Desktop-Wails%20v2-C53D4E?logo=wails&amp;logoColor=white"></a>
</p>

<p align="center">
  <a href="LICENSE"><img alt="Apache License 2.0" src="https://img.shields.io/badge/License-Apache%202.0-166652"></a>
  <a href="bench/benchmark.md"><img alt="WorkBench" src="bench/workbench.svg"></a>
  <a href="#部署方式"><img alt="Storage · SQLite / PostgreSQL" src="https://img.shields.io/badge/Storage-SQLite%20%2F%20PostgreSQL-4169A1?logo=postgresql&amp;logoColor=white"></a>
  <a href="deploy/helm/sre-agent-harness/"><img alt="Deploy · Kubernetes" src="https://img.shields.io/badge/Deploy-Kubernetes-326CE5?logo=kubernetes&amp;logoColor=white"></a>
  <a href="#事故回放"><img alt="Inference · vLLM / SGLang" src="https://img.shields.io/badge/Inference-vLLM%20%2F%20SGLang-6554C0"></a>
</p>

<p align="center"><a href="README.md">English</a> · 简体中文</p>

<div align="center">

[快速开始](#快速开始) · [处置流程](#处置流程) · [事故回放](#事故回放) · [部署方式](#部署方式) · [参与贡献](#参与贡献) · [使用参考](docs/reference.zh-CN.md)

</div>

<p align="center">
  <a href="docs/images/desktop-work-outcome.zh-CN.png"><img src="docs/images/desktop-work-outcome.zh-CN.png" width="880" alt="桌面端显示 checkout 回滚已验证，错误率为 0.2%"></a><br>
  <sub>模拟 checkout 事故 · 回滚完成后，系统持续观测，确认错误率稳定在 1% 以下。</sub>
</p>

## 快速开始

在仓库根目录运行下面的命令，模拟一次 checkout 服务故障。准备好 Go 1.26.12、Bash、Python 3、curl 和 shasum 即可。[演示脚本](scripts/work/demo.sh)会启动本地服务，使用临时 SQLite 数据库和模拟指标，无需模型密钥或 Kubernetes 集群。

```bash
BASE_URL= scripts/work/demo.sh
```

注意审批通过和服务恢复的时间差。审批提交的动作哈希不匹配时，接口返回 HTTP 422。正确审批后，接口返回 HTTP 200。回滚完成后，系统还要按[验收规则](scripts/work/harness.local.json)确认错误率持续 30 秒低于 1%，任务才会进入 `SUCCEEDED` 状态。

<p align="center">
  <img src="docs/images/incident-work-demo.gif" width="820" alt="终端演示先拒绝错误审批，再执行获批的回滚，最后确认错误率达标"><br>
  <sub>本地模拟演示 · 动图已缩短等待时间</sub>
</p>

## 处置流程

![从告警到恢复验证的架构，包含 Work 引擎、审批、下发与共享存储](docs/images/architecture.zh-CN.svg)

**Work** 记录“恢复 checkout 服务可用性”这样的长期目标，等待审批或进程重启后仍可继续。**Run** 记录 Agent 的一次调查或规划。同一个 Work 可以经历多次 Run。

| 阶段 | 系统如何判断 |
| --- | --- |
| 调查 | 将观测证据与根因假设关联。即使服务已恢复，根因仍可保留为待确认。 |
| 授权 | 核对操作范围、资源版本和预算。审批绑定具体变更，修改方案后不能沿用旧审批。 |
| 执行 | 先记录动作意图，再下发请求。结果未知时，先核查目标状态，再决定是否重试。 |
| 验证 | 在规定的时间窗口内检查业务指标，分别记录动作结果和服务恢复结论。 |
| 复盘 | 对照证据、动作、成本和恢复时间。已复核的事故可用于策略推荐，基于历史记录的自动授权默认关闭。 |

[Work 引擎](internal/workengine/)负责协调任务，[SRE 插件](plugins/sre/)对接可观测平台和基础设施。客户端可通过 [HTTP API](docs/reference.zh-CN.md#api) 或 [Go SDK](pkg/workclient/) 接入。

## 事故回放

[基准报告](bench/benchmark.md) · [多轮模型对比与 GPU 评测](plugins/sre/OPERATIONS.zh-CN.md#多轮模型与-gpu-采样)

**首 Token 延迟升高，就该扩容 Prefill 吗？** 在[用例 008](bench/cases/008_inference_ttft_queue_saturation.json) 中，首 Token 延迟（TTFT）升高，后续每个 Token 的输出耗时（TPOT）仍然达标。WorkBench 在同一段队列积压场景中，分别改变可用 GPU 数量和动作执行结果。

![Prefill 扩容模拟回放。基线下发一次并验证恢复，需要八张 GPU 但仅有四张时不下发，结果未知时不重复下发。](docs/images/workbench-pressure.zh-CN.png)

在真实的 vLLM 或 SGLang 部署中，[容量检查](internal/placement/fit.go)还会逐节点判断新副本能否放下。例如，两台节点各剩 4 张 GPU，无法容纳一个要求单节点 8 张 GPU 的副本。图中的故障只模拟了总量不足。

先跑离线用例集，再复现图中的[两种故障](bench/variants/inference-pressure.json)。

```bash
go run ./cmd/harness work-bench run bench/cases
go run ./cmd/harness work-bench compare bench/cases/008_inference_ttft_queue_saturation.json \
  -variants bench/variants/inference-pressure.json -out pressure.json
```

第二条命令**预期返回退出码 1**。两种故障场景均进入 `BLOCKED` 状态，未达到基线的恢复目标。打开 `pressure.json`，查看 `trials[].result.dispatches` 即可核对下发次数。回放使用模拟时钟和执行器，图中结果仅用于评估处置行为，不能据此推算生产延迟。

<details>
<summary>在同一场事故中对比在线模型的决策</summary>

将 `HARNESS_BENCH_MODEL_URL` 设为已获准使用、以 `/v1` 结尾的 OpenAI 兼容端点。远程端点需使用 HTTPS。按需设置 `HARNESS_BENCH_MODEL_KEY`。先核对[模型名称](bench/variants/live-inference.json)，仅发送已脱敏且获准共享的用例。

```bash
go run ./cmd/harness work-bench compare bench/cases/008_inference_ttft_queue_saturation.json \
  -variants bench/variants/live-inference.json -live bench/variants/ttft-decision.json -out report.json
```

每个模型在同一决策点选择预设动作或放弃操作。审批、执行和后续指标均在模拟环境中回放。模型推理耗时和 Token 用量见 `trials[].inference`。

</details>

## 部署方式

[安装 CLI 与部署 Docker、Helm](docs/distribution.md) · [发布检查](docs/distribution.md#release-checks--发布检查)

| 模式 | 启动命令 | 适用场景 |
| --- | --- | --- |
| [桌面端](desktop/README.zh-CN.md) | `desktop/build.sh run` | 桌面应用内置 SQLite，也可连接团队服务端 |
| [本地 CLI](docs/reference.zh-CN.md#本地命令) | `go run ./cmd/harness local` | 单用户 SQLite。使用 `harness local init` 配置推理模型 |
| [团队服务端](docs/reference.zh-CN.md#部署) | `go run ./cmd/harness all` | 团队共享 PostgreSQL，启动前配置数据库连接 |

使用 CLI 时，另开终端运行 `go run ./cmd/harness chat`，输入 `diagnose high latency service=checkout`。如需配置模型提供方，可在启动本地服务前运行 `go run ./cmd/harness local init`。

在本机试用团队模式时，先在 PostgreSQL 14 或更高版本中创建 `harness` 数据库，再执行 `export HARNESS_DATABASE_URL=postgres://localhost/harness`。分进程部署 API、Worker 和 Scheduler 时需要 NATS JetStream。

上线前请查看[配置示例](deploy/harness.example.yaml)和[生产部署基线](docs/reference.zh-CN.md#生产部署基线)。`deploy/` 目录还提供 [Kubernetes 清单](deploy/k8s/harness.yaml)、[Grafana 看板](deploy/observability/harness-dashboard.json)和[告警规则](deploy/observability/harness-alerts.yaml)。

## 参与贡献

提交事故回归用例时，请说明初始观测、允许执行的动作，以及哪些证据能证明服务已经恢复。可以从[已有用例](bench/cases/)开始，移除敏感数据后，在 PR 中附上回放结果。

```bash
go test ./...
scripts/inference-acceptance.sh
```

另见[自定义运行时](examples/custom-harness/)、[CI 检查](.github/workflows/ci.yml)和[推理服务运维指南](plugins/sre/OPERATIONS.zh-CN.md)。

[贡献指南](CONTRIBUTING.md) · [安全报告](SECURITY.md) · [路线图](ROADMAP.md) · [变更记录](CHANGELOG.md) · [Apache-2.0](LICENSE)
