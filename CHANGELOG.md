# Changelog / 变更记录

## Unreleased / 尚未发布

- Compare deployment proofs and replay the previous stable suite before release. CI checks approval, rollback, recovery and dispatch counts.
- 发布前比较部署证明并重放稳定版用例。CI 检查审批、回滚、恢复和下发次数。
- Add time-bounded multi-turn model evaluation and an optional read-only serving capacity report.
- 新增按时间截断证据的多轮模型评测与可选的推理容量只读报告。
- Package the CLI, desktop apps, container image and Helm chart. Introduce Apache-2.0 licensing and bilingual contribution guidance.
- 提供命令行、桌面端、容器镜像和 Helm 发布流程，加入 Apache-2.0 许可及双语贡献指南。

PostgreSQL now starts at `0053_baseline`. Existing databases require an [offline upgrade and verified backup](docs/reference.md#postgresql-runtime-rollback). Single-decision plans remain supported.

PostgreSQL 统一使用 `0053_baseline`。存量库须先[验证备份并离线升级](docs/reference.zh-CN.md#postgresql-运行时回滚)。单轮决策配置继续可用。
