# Roadmap / 路线图

This roadmap tracks acceptance criteria. It makes no delivery-date commitments. See the [changelog](CHANGELOG.md) for shipped changes and the [benchmark](bench/benchmark.md) for current offline results.

本路线图记录验收条件，未承诺发布日期。已完成的变更见[变更记录](CHANGELOG.md)，当前离线数据见[回放报告](bench/benchmark.md)。

| Area / 方向 | Available / 已具备 | Next evidence / 下一步验证 |
| --- | --- | --- |
| Recovery / 恢复 | Incident replay and stable metric windows / 回放和稳定窗口验证 | Compare recovery under simultaneous regional failures / 多区域同时故障下的恢复对比 |
| AI infrastructure / 推理基础设施 | Placement checks and read-only capacity reports / 逐节点检查和容量报告 | Validate scheduled replicas, model loading and real traffic recovery on isolated GPU hardware / 隔离 GPU 环境的调度、模型加载与真实流量恢复 |
| Evaluation / 评测 | Time-bounded model turns and simulated dispatch / 限时证据与多轮决策 | Measure confidence intervals across repeated blind trials and model revisions / 跨版本重复盲测与置信区间 |
| Diagnosis / 诊断 | Request evidence and incident reviews / 请求证据与事故复核 | Validate causal claims against controlled trace experiments / 用受控追踪实验验证因果判断 |
| Distribution / 交付 | Build workflows and checksum verification / 构建流程与校验和 | Independent verification of artifact signatures and provenance / 独立验证签名与构建来源 |

Propose reproducible scenarios through the [incident form](https://github.com/rainyZhou2/SreAgentHarness/issues/new?template=incident.yml). Please remove sensitive data first.

欢迎使用事故模板贡献可复现场景，提交前请先脱敏。
