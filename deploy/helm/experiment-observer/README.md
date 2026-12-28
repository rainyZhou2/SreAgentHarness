# 实验观察器

将一个 Helm release 安装到独立实验命名空间。观察器和六个实验单元各自拥有单副本 Deployment 和 ClusterIP Service，均使用 HTTPS 8443。每个单元单独调度，Pod UID 通过 `SRE_UNIT` 注入。副本可位于相同节点，不能由此推断物理故障隔离。观察器单副本使用 Recreate，升级期间会短暂不可用。

## 安装前

1. 使用支持 NetworkPolicy 的 CNI，预建独立命名空间，例如 `observer-lab`，限制创建 Pod、更新标签及网络策略的权限。避免其他放行策略覆盖隔离边界。Chart 不创建命名空间、ServiceAccount 或 RBAC，所有 Pod 均关闭凭据自动挂载，以 UID/GID 65532、只读根文件系统运行。
2. 将 `tests/values.yaml` 复制到部署目录另存并替换所有离线测试数据。提供固定摘要的观察器镜像和三组真实的 `value`、`image`、`digest`。镜像格式为 `repository@sha256:<64 位小写十六进制>`。每个变体的值和业务摘要都须唯一。不要在 `config` 内填写凭据或 variants。Chart 自动按 original、mitigation、correction 顺序生成各组的两个 HTTPS 地址。其余字段由观察器启动时校验。
3. 预置下表中的 Secret。以 release 名 `trial` 为例，名称前缀为 `exp-trial`。release 名最长 45 个字符，不能带点。每个单元用专属证书，证书 SAN 必须包含对应短 Service 名。观察器证书还应包含调用方使用的完整 DNS 名。

| Secret | 键 | 用途 |
| --- | --- | --- |
| `exp-trial-observer-tls` | tls.crt、tls.key | 观察器 /tls |
| `exp-trial-auth` | token | 观察器 /auth/token |
| `exp-trial-trust` | ca.crt | 观察器 /trust/ca.crt，信任单元、指标与金丝雀端点 |
| `exp-trial-<角色>-<序号>-tls` | tls.crt、tls.key | 每个实验单元独立的 /tls。角色为 original、mitigation、correction，序号为 1 或 2 |

4. 仅允许 `clientNamespace`（默认为 release 命名空间）中带 `sre-harness.io/experiment-client: trial` 标签的客户端 Pod 访问观察器。观察器需能访问集群 DNS、实验单元、指标及金丝雀端点。请在目标环境按实际地址限制其出站。单元的出站全部禁止，入站仅向同 release 的观察器开放 TCP 8443。单元镜像需自行启动 HTTPS 服务，读取 /tls、SRE_UNIT、SRE_VALUE 和 SRE_DIGEST。单元 TCP 就绪仅检查监听端口，TLS、响应及身份由观察器复核。
5. 预留可由 fsGroup 65532 写入、支持 SQLite 文件锁和持久化的存储。默认申请 1 GiB ReadWriteOnce PVC，使用集群默认 StorageClass。已有卷用 `existingClaim` 显式绑定，请确保没有其他写入者。

## 离线检查、安装和卸载

在 Chart 目录执行前三条命令即可离线检查。Ruby 测试使用标准库，支持通过 HELM 环境变量指定 Helm 路径。安装和卸载命令仅用于已经准备好的实验环境。

```sh
helm lint --strict . -f tests/values.yaml --namespace observer-lab
helm template trial . -f tests/values.yaml --namespace observer-lab
ruby tests/render.rb

helm upgrade --install trial . -n observer-lab -f /path/to/operator-values.yaml --wait
helm uninstall trial -n observer-lab --wait
```

卸载前先停止触发实验，等待在途请求完成并备份回执。卸载删除观察器、实验单元、Service、ConfigMap 和网络策略。预置的 Secret 和带 `helm.sh/resource-policy: keep` 的 `exp-trial-receipts` PVC 保留。重新安装时在配置中设置 `existingClaim: exp-trial-receipts` 并核对 `/data/receipts.db`。保留策略不能防止命名空间删除或磁盘损坏。禁止以删除整个命名空间代替卸载。

## 业务接入

参阅仓库 `docs/controlled-experiments.zh-CN.md` 的指标、路由、身份响应头和人工恢复流程。观察器和六个隔离单元使用不同的启动命令。观察器镜像来自仓库根 Dockerfile，每个实验单元由运维方提供对应业务镜像。`config.expected` 是业务响应体摘要，业务镜像的 `digest` 用于标识生效配置。`config.metrics` 和 `config.canary` 是独立的 HTTPS 源地址。所有地址必须不同。认证令牌至少 24 字节。

将主程序的 `lifecycle[].endpoint.url` 设为 `https://exp-trial-observer.observer-lab.svc:8443`，`ca_file` 和 `token_file` 使用客户端只读挂载的证书与令牌路径。`lifecycle[].grants[]` 的目标、指标、环境和三个变更值需与本发布一致。按主程序原有授权要求配置独立审批人，优先在隔离环境验证历史样本、请求级故障和回切，缺任一条件时不应启用生产写入。

## 单独构建观察器镜像

需要将观察器单独分发时，在仓库根目录运行下列命令。离线构建前需在受信任环境准备 `go.mod` 指定的工具链、平台依赖缓存和 Docker。`go mod download` 只在准备缓存时需要网络。

```sh
go mod download
scripts/release/package-observer.sh local.test/experiment-observer:local linux/arm64
scripts/release/check-observer.sh
```

也可指定 `linux/amd64`。省略平台时按本机 Go 架构选择 Linux 目标。构建使用 `GOPROXY=off`、静态二进制与 `FROM scratch`，上下文只包含程序和许可证。脚本生成本地标签，不上传镜像。Chart 部署时应使用实际导入集群或受信任仓库后的镜像摘要。

验收脚本需要 Helm、Ruby、OpenSSL 与 curl。它单独构建当前架构的临时镜像，检查非 root 身份、缺配置拒绝启动、只读根文件系统、TLS 探针和未认证请求拒绝，退出时清理临时容器、镜像与证书。该检查使用临时数据盘，重启后回执持久性需要在真实 PVC 上另外验收。
