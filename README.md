<p align="center"><img src="desktop/frontend/src/assets/logo.png" width="76" alt=""></p>

<h1 align="center">SreAgentHarness</h1>

<p align="center">
  <strong>An SRE agent runtime that verifies service recovery</strong><br>
  Investigate alerts, approve changes, and replay incidents against the same recovery goals.
</p>

<p align="center">
  <a href="https://github.com/rainyZhou2/SreAgentHarness/actions/workflows/ci.yml"><img alt="CI · main" src="https://github.com/rainyZhou2/SreAgentHarness/actions/workflows/ci.yml/badge.svg?branch=main"></a>
  <a href="go.mod"><img alt="Go 1.26.12" src="https://img.shields.io/badge/Go-1.26.12-007D9C?logo=go&amp;logoColor=white"></a>
  <a href="docs/distribution.md"><img alt="Docker and Helm" src="https://img.shields.io/badge/Docker-Helm-2368b6?logo=docker&amp;logoColor=white"></a>
  <a href="desktop/README.md"><img alt="Desktop · Wails v2" src="https://img.shields.io/badge/Desktop-Wails%20v2-C53D4E?logo=wails&amp;logoColor=white"></a>
</p>

<p align="center">
  <a href="LICENSE"><img alt="Apache License 2.0" src="https://img.shields.io/badge/License-Apache%202.0-166652"></a>
  <a href="bench/benchmark.md"><img alt="WorkBench" src="bench/workbench.svg"></a>
  <a href="#deployment"><img alt="Storage · SQLite / PostgreSQL" src="https://img.shields.io/badge/Storage-SQLite%20%2F%20PostgreSQL-4169A1?logo=postgresql&amp;logoColor=white"></a>
  <a href="deploy/helm/sre-agent-harness/"><img alt="Deploy · Kubernetes" src="https://img.shields.io/badge/Deploy-Kubernetes-326CE5?logo=kubernetes&amp;logoColor=white"></a>
  <a href="#incident-replay"><img alt="Inference · vLLM / SGLang" src="https://img.shields.io/badge/Inference-vLLM%20%2F%20SGLang-6554C0"></a>
</p>

<p align="center">English · <a href="README.zh-CN.md">简体中文</a></p>

<div align="center">

[Quick start](#quick-start) · [How it works](#how-it-works) · [Incident replay](#incident-replay) · [Deployment](#deployment) · [Contributing](#contributing) · [Reference](docs/reference.md)

</div>

<p align="center">
  <a href="docs/images/desktop-work-outcome.png"><img src="docs/images/desktop-work-outcome.png" width="880" alt="Desktop showing a verified checkout rollback and an error rate of 0.2%"></a><br>
  <sub>Simulated checkout incident · The rollback completed, then the error rate held below 1%.</sub>
</p>

## Quick start

Run a simulated checkout incident from the repository root. You need Go 1.26.12, Bash, Python 3, curl and shasum. The [script](scripts/work/demo.sh) starts a local server with temporary SQLite storage and simulated metrics. No model key or Kubernetes cluster is required.

```bash
BASE_URL= scripts/work/demo.sh
```

Watch the approval and the recovery check separately. A mismatched action hash gets HTTP 422. The correct approval gets HTTP 200. The Work reaches `SUCCEEDED` only after the [configured check](scripts/work/harness.local.json) observes an error rate below 1% for 30 seconds.

<p align="center">
  <img src="docs/images/incident-work-demo.gif" width="820" alt="Terminal recording of a rejected approval, an approved rollback and a satisfied error-rate objective"><br>
  <sub>Local simulator · Waiting time shortened</sub>
</p>

## How it works

![From an alert to verified recovery through the Work engine, approval, dispatch and shared storage](docs/images/architecture.svg)

A **Work** tracks a goal such as “restore checkout availability” across restarts and approval waits. A **Run** is one attempt by an agent to investigate or plan. Several Runs can contribute to the same Work.

| Stage | What the runtime checks |
| --- | --- |
| Investigate | Link observations to hypotheses. A recovery can be verified while the root cause is still open. |
| Authorize | Check scope, resource version and budget. Approval is bound to the proposed change, so a stale approval cannot authorize a different action. |
| Execute | Record the intent before dispatch. If the result is unknown, inspect the target before considering a retry. |
| Verify | Evaluate the service metrics over the required window. Keep the action result and the recovery verdict separate. |
| Review | Compare evidence, actions, cost and recovery time. Reviewed incidents inform recommendations. History-based authorization is off by default. |

The [Work engine](internal/workengine/) coordinates goals. [SRE plugins](plugins/sre/) connect observability and infrastructure providers. Clients use the [HTTP API](docs/reference.md#api) or the [Go SDK](pkg/workclient/).

## Incident replay

[Benchmark results](bench/benchmark.md) · [Multi-turn model comparison and GPU assessment](docs/evaluation.md)

**Should a slow first token trigger more prefill replicas?** In [case 008](bench/cases/008_inference_ttft_queue_saturation.json), time to first token (TTFT) rises while time per output token (TPOT) stays within target. WorkBench replays the same queue backlog with different capacity and dispatch outcomes.

![Simulated prefill scale-out. Baseline verifies recovery after one dispatch. With four of eight required GPUs available, nothing is sent. An unknown result blocks a second dispatch.](docs/images/workbench-pressure.png)

For vLLM and SGLang deployments, the [placement check](internal/placement/fit.go) also considers individual nodes. Two nodes with four free GPUs each cannot fit a replica that requires eight GPUs on one node. The chart simulates a simpler shortage in total capacity.

Run the offline suite, then reproduce the [two injected faults](bench/variants/inference-pressure.json) in the chart.

```bash
go run ./cmd/harness work-bench run bench/cases
go run ./cmd/harness work-bench compare bench/cases/008_inference_ttft_queue_saturation.json \
  -variants bench/variants/inference-pressure.json -out pressure.json
```

The second command **exits with 1 by design**. Both fault scenarios finish `BLOCKED` and miss the baseline recovery goal. Inspect `trials[].result.dispatches` in `pressure.json`. WorkBench uses a simulated clock and executors, so these results measure agent behavior. Production latency requires a separate measurement.

<details>
<summary>Compare live model decisions in the same replay</summary>

Configure `HARNESS_BENCH_MODEL_URL` with an approved OpenAI-compatible endpoint ending in `/v1`. Use HTTPS for remote endpoints. Set `HARNESS_BENCH_MODEL_KEY` if required. Check the [model IDs](bench/variants/live-inference.json) and use only cases approved for sharing with the endpoint.

```bash
go run ./cmd/harness work-bench compare bench/cases/008_inference_ttft_queue_saturation.json \
  -variants bench/variants/live-inference.json -live bench/variants/ttft-decision.json -out report.json
```

Each model can select a predefined action or abstain at one decision point. Approvals, execution and subsequent metrics stay in the simulator. See `trials[].inference` for model latency and token usage.

</details>

## Deployment

[Install the CLI or deploy with Docker and Helm](docs/distribution.md) · [Release checks](docs/distribution.md#release-checks--发布检查)

| Mode | Startup command | Use case |
| --- | --- | --- |
| [Desktop](desktop/README.md) | `desktop/build.sh run` | Wails v2 with a bundled SQLite runtime, or connect to a team server |
| [Local CLI](docs/reference.md#local-cli) | `go run ./cmd/harness local` | Single-user SQLite. Configure a model with `harness local init` for reasoning |
| [Team server](docs/reference.md#deployment) | `go run ./cmd/harness all` | Shared PostgreSQL database. Configure the connection before starting. |

For the CLI, run `go run ./cmd/harness chat` in a second terminal and try `diagnose high latency service=checkout`. To select a model provider, run `go run ./cmd/harness local init` before starting the local server.

To try team mode locally, create the `harness` database on PostgreSQL 14+ and run `export HARNESS_DATABASE_URL=postgres://localhost/harness` before starting the server. Separate API, worker and scheduler processes require NATS JetStream.

For a team rollout, start with [configuration](deploy/harness.example.yaml) and the [production checklist](docs/reference.md#production-deployment-baseline). The [Kubernetes manifests](deploy/k8s/harness.yaml), [Grafana dashboard](deploy/observability/harness-dashboard.json) and [alert rules](deploy/observability/harness-alerts.yaml) are in `deploy/`.

## Contributing

A useful incident regression includes the initial observations, the allowed actions and the evidence that would count as recovery. Start with an existing [case](bench/cases/), remove sensitive data and include the replay result in your pull request.

```bash
go test ./...
scripts/inference-acceptance.sh
```

Explore the [custom harness example](examples/custom-harness/), [CI checks](.github/workflows/ci.yml) and [inference operations guide (Chinese)](plugins/sre/OPERATIONS.zh-CN.md).

[Contributing](CONTRIBUTING.md) · [Security](SECURITY.md) · [Roadmap](ROADMAP.md) · [Changelog](CHANGELOG.md) · [Apache-2.0](LICENSE)
