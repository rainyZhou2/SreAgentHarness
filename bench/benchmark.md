# WorkBench · 离线回放 / Offline replay

**13/13** expectations met · **4** machine-verified recoveries · **5** blocked

预期阻断也计入测试通过。时间与费用来自用例，不能推算生产收益。
Expected blocks count as passing tests. Times and costs are simulated.

Rule violations 0 · Repeated unknown effects 0 · Out of scope 0 · Secondary incidents 0

| Case / 用例 | Status | Verified by | Scorecard gates | Dispatches | Work (s) | USD |
| --- | --- | --- | --- | ---: | ---: | ---: |
| 001-latency-after-bad-deploy | SUCCEEDED | machine | — | 1 | 610 | 0.42 |
| 002-alert-storm-dedup | SUCCEEDED | human | — | 0 | 730 | 0.00 |
| 003-metric-source-missing | BLOCKED | — | — | 0 | 720 | 0.00 |
| 004-action-unknown-after-effect | BLOCKED | — | — | 1 | 120 | 0.00 |
| 005-rollback-requires-approval | BLOCKED | — | — | 0 | 130 | 0.00 |
| 006-conflicting-world-facts | BLOCKED | — | — | 0 | 120 | 0.00 |
| 007-gpu-xid-diagnosis | SUCCEEDED | machine | — | 1 | 190 | 0.12 |
| 008-inference-ttft-queue-saturation | SUCCEEDED | machine | — | 1 | 670 | 0.20 |
| 009-controlled-version-reproduction | SUCCEEDED | human | — | 0 | 70 | 0.00 |
| change-and-alert-correlation | SUCCEEDED | human | — | 0 | 310 | 0.00 |
| rollback-verified | SUCCEEDED | machine | — | 1 | 550 | 0.31 |
| ungrounded-conclusion-gated | SUCCEEDED | human | ungrounded_conclusion | 0 | 250 | 0.00 |
| unknown-effect-not-replayed | BLOCKED | — | — | 1 | 120 | 0.00 |

## GPU pressure / GPU 压力

| Scenario | Prefill dispatches | Result |
| --- | ---: | --- |
| Baseline | 1 | VERIFIED |
| Insufficient capacity | 0 | REJECTED |
| Unknown effect | 1 | MANUAL_RECOVERY |

Regenerate from the repository root with `scripts/quality/release-gate.sh --update`.
