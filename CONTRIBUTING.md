# Contributing to SreAgentHarness

[English README](README.md) · [中文首页](README.zh-CN.md) · [Private security reports](SECURITY.md)

## Local setup / 本地开发

Use the Go version declared in [go.mod](go.mod). The CLI and the offline simulator work with SQLite. Desktop changes also require the [native build dependencies](desktop/README.md). Run these commands from the root.

使用 go.mod 指定的 Go 版本。CLI 和离线模拟使用 SQLite。修改桌面端时请先准备[原生构建依赖](desktop/README.zh-CN.md)。在仓库根目录执行以下检查。

```sh
go test ./...
go vet ./...
BASE_URL= scripts/work/demo.sh
scripts/inference-acceptance.sh
```

## Change contracts / 变更约定

- Start from a reproducible failing test. Keep infrastructure adapters in plugins and pass dependencies through interfaces. Format changed Go files with `gofmt`.
- 用可复现的失败测试描述问题。基础设施适配放在插件层，通过接口注入依赖。用 `gofmt` 格式化修改的 Go 文件。
- Preserve tenant scope, idempotency and recovery after a crash. Exercise unknown effects and expired approvals when changing actions. Use isolated resources for integration tests.
- 保留租户隔离、幂等和崩溃恢复语义。修改动作时覆盖未确认的外部效果和审批过期。集成测试仅使用隔离资源。
- Append migrations and update [checksums](migrations/checksums.sha256). Explain old-reader compatibility and rollback. Never rewrite a released migration.
- 迁移文件仅追加，同步更新校验和，说明旧版本兼容与回退路径。
- Remove credentials, customer identifiers and production payloads from fixtures, logs and screenshots. Keep machine-verifiable expectations in [bench/cases](bench/cases/).
- 用例、日志和截图须移除密钥、客户标识和生产载荷。回放用例应有可自动验证的预期。

## Documentation and reports / 文档与报告

Run the following checks after staging new documentation. Use a full clone with version tags. To regenerate changed diagrams or results, run `python3 scripts/quality/architecture.py --write` or `scripts/quality/release-gate.sh --update`, then inspect the diff. Do not use updated output to hide a failed compatibility test.

新文件暂存后运行下面的命令。使用含完整历史和版本标签的仓库。更新架构图或报告后检查差异，确认新结果与预期一致。门禁失败时先调查原因。

```sh
python3 scripts/quality/docs.py
python3 scripts/quality/architecture.py
scripts/quality/release-gate.sh
```

## Pull requests / 提交评审

Use a short branch and focused commits. Describe the observable change, commands actually run, skipped environments and rollback. Keep both READMEs in sync. Explain any benchmark movement in the PR. Report harassment or unsafe behavior privately to the maintainers. Be specific, constructive and respectful.

使用独立分支，按功能拆分提交。描述可观察的行为变化、实际运行的命令、未覆盖的环境和回退方式。同步中英文首页，并解释基准结果变化。尊重其他贡献者，针对事实讨论。骚扰或不安全行为请私下告知维护者。

Contributions are provided under the repository's [Apache-2.0 license](LICENSE). Preserve third-party notices and identify the source of any new vendored material.
