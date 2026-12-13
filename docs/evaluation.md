# Inference evaluation

[English README](../README.md) · [中文操作指南](../plugins/sre/OPERATIONS.zh-CN.md)

## Model comparison

Run from the repository root. The local profile uses the Docker Desktop Model Runner socket on macOS. Pull the two models listed in [the manifest](../bench/variants/live-inference.json) first. Use a private directory for reports because they contain model reasoning summaries and incident identifiers.

```sh
mkdir -p .tmp
docker model pull ai/qwen2.5:0.5B-F16
docker model pull ai/qwen2.5:1.5B-F16
scripts/inference-acceptance.sh --multi-turn-local .tmp/turns.json
```

For an approved OpenAI-compatible endpoint, set `HARNESS_BENCH_MODEL_URL` ending in `/v1` and optionally `HARNESS_BENCH_MODEL_KEY`. Use HTTPS outside loopback. Substitute the model identifiers in a private copy of the manifest and send only sanitized cases.

```sh
go run ./cmd/harness work-bench compare bench/scenarios/ttft-multi-turn.json \
  -variants bench/variants/live-inference.json -live bench/variants/ttft-multi-turn.json -out .tmp/turns.json
```

The [scenario](../bench/scenarios/ttft-multi-turn.json) has no scripted model answers. At 30 simulated seconds the model sees latency and cost signals. At three minutes it can revise its provisional choice using the queue evidence and its own earlier assessment. Only the last choice can propose a predefined action. The runtime replays both outputs as separate Runs in isolated SQLite. A failed response stops subsequent requests for that model. Approvals, dispatch, metric changes and recovery time are simulated.

The plan supports up to seven read-only assessments followed by one decision. Use consecutive Run stages and strictly increasing evidence cutoffs. Each request has a 90-second timeout and a 384-token output budget. Compare `trials[].turns` for stage, cutoff, hashes, token counts and real inference latency. `inference` repeats the final attempted turn for compatibility. Avoid double counting it. A zero cost without model pricing is unknown. Exit 1 with a complete report indicates failed expectations or regression. Inspect each trial before using it to assess a model.

## Read-only GPU environment

Use an approved isolated environment with sustained requests, DCGM, Prometheus and Kubernetes read permissions. Configure `ai_infra.inference`, the serving pools, selectors and cost bounds following the [operator guide](../plugins/sre/OPERATIONS.zh-CN.md). Use a dedicated read-only identity. Never store credentials or raw reports in Git.

```sh
scripts/inference-acceptance.sh --live-readonly /absolute/path/to/sre.json /absolute/path/to/new-report.json
```

With a new absolute output path, the probe collects three snapshots per service at least 15 seconds apart. Each sample requires live token throughput, latency, configured queues and a successful scale-out preflight. Forecasts describe proposed capacity. `within_latency_slo` records whether the configured targets were met, independently of probe success. The probe neither dispatches a change nor verifies that new pods can be scheduled. Omit the report path for a single preflight. The report is created only after all checks succeed.
