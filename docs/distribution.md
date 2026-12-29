# Distribution / 安装与发布

[English](../README.md) · [简体中文](../README.zh-CN.md) · [Workflow](../.github/workflows/release.yml)

## CLI

Choose a published stable tag from [GitHub Releases](https://github.com/rainyZhou2/SreAgentHarness/releases). From a trusted checkout, set `VERSION` to that tag. Before the first release use the source build below. The installer checks the selected archive against the release checksum list and checks the executable version before replacing an existing file. These checks detect corruption. They do not authenticate a compromised release account.

请从正式发布页选择已有版本，将 `VERSION` 设置为完整标签。首版发布前请使用源码构建。安装器先检查归档的 SHA-256 和可执行文件版本，再替换原文件。校验和能发现文件损坏，不能验证发布账户是否可信。

```sh
scripts/install.sh "$VERSION"
"$HOME/.local/bin/harness" version
```

Linux and macOS support amd64 and arm64. Override `HARNESS_BIN_DIR` for the destination or `HARNESS_RELEASE_DIR` for a local directory containing the archives and `SHA256SUMS.txt`. For Windows amd64, compare `Get-FileHash -Algorithm SHA256` with the published checksum before extracting the zip.

Linux 和 macOS 支持 amd64、arm64。可用 `HARNESS_BIN_DIR` 设置安装目录，或用 `HARNESS_RELEASE_DIR` 指向含归档与 `SHA256SUMS.txt` 的本地目录。Windows amd64 先用 PowerShell 校验 ZIP 的 SHA-256，再解压使用。

```sh
go build -o harness ./cmd/harness
./harness version
docker build --build-arg VERSION=v0.0.0 -t sre-harness-acceptance:local .
docker run --rm --network none sre-harness-acceptance:local version
```

If the Go module proxy is unavailable inside the builder, use a populated local Go module cache and BuildKit. The packaging script verifies the cache and supplies a temporary vendor directory to the same Dockerfile. Go compilation runs without network access. Docker still needs access to the Go builder image or its local cache. Both paths produce a static, non-root runtime with public CAs and embedded timezone data.

容器内无法访问 Go 模块代理时，可以用已填充的本机 Go 模块缓存和 BuildKit。打包脚本校验缓存并向同一份 Dockerfile 传入临时 vendor 目录。编译期间禁网，Docker 仍需能取得 Go 构建基础镜像或对应缓存。两条路径都使用非 root 静态运行镜像，含 CA 证书与内嵌时区数据。可用以下命令在本机架构上构建，并在新建的临时 kind 集群验证安装与升级。

```sh
scripts/release/package-harness.sh sre-harness-acceptance:cached "linux/$(go env GOARCH)" v0.0.0
HARNESS_CHART_IMAGE=sre-harness-acceptance:cached scripts/release/check-chart.sh --kind-local
```

镜像标签可以包含提交号。第三个参数是插件核心版本，默认值为 `dev`，也可传 `v0.0.0` 或带预发布标识的版本。裸提交号和 `+` 构建元数据会使插件兼容性检查失败，打包脚本会在构建前拒绝这两种格式。

## Helm

[Chart values](../deploy/helm/sre-agent-harness/values.yaml) · [Token schema](../deploy/tokens.example.json) · [PostgreSQL rollback](reference.md#postgresql-runtime-rollback)

Provision PostgreSQL 14+, NATS with JetStream and a shared writable PVC before installation. Create the following resources in the destination namespace through your secret manager. Keep runtime logins separate from migration owners. Runtime roles need grants on application tables and sequences without superuser or BYPASSRLS. Give runtime logins read-only access to the migration ledger and scheduler gate. Existing 0051/0052 databases require a separate offline conversion by the owner with database CREATE permission before Helm upgrade. Grant access to new application tables through default privileges. See the [isolated acceptance script](../scripts/release/check-chart.sh) for test fixtures.

部署前准备 PostgreSQL 14+、启用 JetStream 的 NATS 和共享可写 PVC。使用密钥管理系统在目标命名空间创建以下资源。0051 或 0052 的旧库在 Helm 升级前需要由拥有数据库 CREATE 权限的所有者完成[离线转换](reference.zh-CN.md#postgresql-运行时回滚)。运行身份对迁移账本和调度器退役开关仅有读权限。运行身份应仅有业务表与序列的必要权限，无超级用户或 BYPASSRLS 权限。提前配置新表的默认授权。

| Object | Required data / 必需内容 |
| --- | --- |
| Secret `harness-runtime` | `database-url`, `nats-url`, `tokens.json`, `tools.json` |
| Secret `harness-migration` | `database-url` for a dedicated migration login / 独立迁移账号 |
| PVC `harness-artifacts` | Multi-node ReadWriteMany, writable by UID/GID 65532 / 多节点共享可写 |

Start with `{}` in `tools.json`. The chart disables action dispatch and service account token mounting. Use read-only integrations for this initial deployment. The migration Job runs before installation and upgrades. Set `migrate=false` only when migrations are managed separately. Rotate token files and restart all roles together after credential changes.

初始工具配置使用 `{}`。Chart 默认关闭动作派发和服务账号令牌挂载。首次部署请使用只读集成。安装与升级前自动执行迁移，仅在独立管理迁移时设 `migrate=false`。凭据轮换后协调重启各角色。

Use the versioned chart archive with `image.digest` taken from `container.txt`. Specify `image.repository` for a mirror or fork. For a source checkout the chart defaults to the local test version. Rendering does not contact a cluster.

已发布版本使用对应的 Chart 包和 `container.txt` 内的镜像摘要。镜像仓库可通过 `image.repository` 覆盖。源码 Chart 缺省版本仅用于测试。下面的渲染命令不访问集群。

```sh
scripts/release/check-chart.sh
helm template harness deploy/helm/sre-agent-harness --set image.tag="$VERSION"
```

On a machine with a local Docker socket, Kind, kubectl, Helm 3 and the test image above, run the following isolated acceptance. It creates a disposable cluster, runs migrations, installs, upgrades and checks API health. It uses a single-node test volume. Multi-node failover needs separate validation.

准备本机 Docker、Kind、kubectl、Helm 3 和上述测试镜像后，可执行隔离验收。脚本创建临时集群，执行迁移、安装、升级和 API 健康检查，再删除集群。单节点卷不能验证多节点故障转移。

```sh
scripts/release/check-chart.sh --kind-local
```

## Release checks / 发布检查

The [release workflow](../.github/workflows/release.yml) accepts stable `vMAJOR.MINOR.PATCH` tags. It reuses CI, packages the CLI and desktop clients, publishes a multi-platform image to GHCR and attaches the chart, digest, checksums and benchmark evidence to the release. Verify package visibility and platform signing credentials before publishing.

CI chooses the highest reachable stable version tag on a different commit. Before the first release it uses `57226251853b454481b2bc69f6e43efef3a76e6f`. Full Git history and tags are required. The candidate runs the old fixtures and the current suite. Compare work durations and costs with a 20% per-case tolerance. A missing required gate, lost verification, extra dispatch, incorrect negative control or stale report fails the check. The configuration proof uses local tier and cannot certify a production environment.

发布工作流仅接受正式版本标签。它会复用 CI，构建 CLI、桌面包和多架构镜像，并将 Helm 包、摘要、校验和及回放证据附在发布页。发版前请确认镜像可见性和各平台签名凭据。

CI 在完整历史中选择与候选提交不同、可达且版本号最高的稳定标签，首版使用上面的固定提交。候选版本分别回放旧用例和当前用例。单例模拟时长或费用升幅超过 20%、必需检查丢失、验证退化、额外派发、负对照异常或报告过期时，门禁失败。默认配置证明只覆盖本地部署层级。
