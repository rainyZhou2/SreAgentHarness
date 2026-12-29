# 本地 Kubernetes 故障盲测

## Helm 主服务并发验收

在仓库根目录运行。需要本地 Docker、Docker Model Runner、Helm、kind、kubectl、OpenSSL、Python 3.9+、Go 和 BuildKit。预先缓存 Go 模块与基础镜像，以及 `kindest/node:v1.35.0`、`python:3.12-slim`、`postgres:17-alpine`、`nats:2.11-alpine` 和 `prom/prometheus:v3.5.0`。集群内需要通过 `model-runner.docker.internal:80/engines/v1` 访问本机的 `ai/qwen2.5:1.5B-F16` 和 `ai/qwen2.5:0.5B-F16`。确认 Docker 能共享系统临时目录。仅用于受信任的本机实验环境，PostgreSQL、NATS 与模型运行器在隔离网络内使用明文协议。

```sh
python3 -B -m unittest discover -s scripts/blind
scripts/release/package-harness.sh local.test/sre-blind:lab
python3 -B scripts/blind/distributed.py local.test/sre-blind:lab .tmp/helm-blind-01 --rounds 2
```

默认两轮，可指定 1 到 10 轮。新预算账本下，验收可安全重试的接管请追加 `--crash-at held --inspect`。可用 `--prometheus-image` 指定已缓存的兼容镜像。输出目录必须全新。每轮使用独立的 kind 集群、kubeconfig、临时凭据与存储。只访问本轮创建的上下文，不推送镜像。退出时回收集群和临时文件。强制中断时按下文核对集群名再清理。

### 盲测与执行边界

1. 一个控制平面、两个工作节点。主服务 Chart 部署 API、Scheduler、Worker 各两副本，启用 `strictSpread`，实查同一角色在不同节点就绪。PostgreSQL 单实例，三个 NATS 节点各运行一个 JetStream 副本。两个工作节点仅共享本轮新建的制品目录。
2. 两条 checkout 链路分别随机抽取受影响的依赖和故障机制，每轮两种机制均出现。无可用端点时请求无法完成，错误响应场景仍返回 HTTP 200，但订单金额为 0，预期为 19。先公布带盐承诺，结束后用 `sha256((nonce + key + fault_kind).encode()).hexdigest()` 复核。注入器通过 Service selector 控制故障与隔离重放，不写业务路由。
3. 两边基线和故障各测 20 个真实订单。并发向第一个 API 副本提交 `POST /api/works`，向另一副本用原幂等键重放，要求同一工单。身份只有 operator 和 viewer。Work、Run、动作与评审走 PostgreSQL 和 JetStream。整改工单由主服务创建。
4. Prometheus 每秒通过 HTTPS 抓取订单计数、依赖探测与路由。每条链路的异常指标包含不可用、金额错误或已绕行的依赖。模型只收到服务范围、指标名、工具说明和实际观测，不接收抽签、候选答案或强制工具选择。Qwen 1.5B 用原生函数调用发起查询，Worker 通过 `prometheus.query` 读取本链路指标。模型根据 HTTP 结果和金额生成诊断、字段及路由转换。适配器校验服务、唯一观测、诊断与提案，缺失、歧义或越权时拒绝。没有任意 PromQL 或任意集群写入权限。
5. Qwen 0.5B 根据候选实验的成功数和失败数单独评审。失败样本不能被批准。服务端仍校验审批、意图、目标 UID、版本和单字段授权。实际写入限于 `blind` 下两份路由 ConfigMap 的 `config.transition`。验证止损至备用后，保持故障，使用四个独立 Pod 做两组相反顺序的实测对照，每组故障臂 20 次全部失败，对照臂 20 次全部成功。
6. 恢复依赖并等待 Prometheus 新样本后，注入器仅向适配器发送该链路的阶段完成信号。整改仍需模型重新查询、独立评审和真实写入。验证自动切换及回切，每 5 秒复查、稳定期 20 秒、验收超时 105 秒。最后同时复发，两边各验 20 个备用订单，再各验 20 个主路订单，配置版本必须保持不变。

### 接管、证据与限制

- 在 PostgreSQL 记录推理请求处于 `INFLIGHT` 时，仅对本轮节点内匹配的 Worker 容器发送 SIGKILL 并替换 Pod。检查原尝试因租约到期变为 `LOST`，同一 Run、同一步由不同 Worker 以更高 fencing token 完成。另替换一个 API 和一个 Scheduler，检查存活副本读到原工单以及三个角色的副本恢复情况。
- 本实验使用 12 秒租约、40 秒单步超时、50 秒确认等待和每批 1 条消息。比对三个 JetStream 监控端点上的流与持久消费者主从同步状态，要求确认位置推进，Run 投递数超过发布数，且重投日志匹配被中断 Run 的 SHA-256 摘要。使用 `--crash-at held` 时，一次性触发器仅在临时数据库中阻塞第一笔发送授权，观察到该尝试的锁标识后终止对应 Worker。要求原预留变为 `RELEASED`，原请求失败且另一 Worker 完成同一步。`--inspect` 另核对四个已提交运行的上下文、观测、导出和跨代次拒绝。默认 `inflight` 保留历史故障切点，若已获发送权且费用未决，必须保留预留并转人工，旧的自动恢复验收会失败。禁止为了通过而重发。核对四个不同的动作效果键、每个工单仅一次已验证动作及实际资源版本变化。
- 每轮保存 `round-N.json`。核对 `passed`、镜像标识、`targets`、`initial`、`final`、`attempts`、`takeover`、`redelivery`、`before`、`after`、`model_calls`、`queries` 和 `lanes`。只读管理接口遇到瞬时错误最多尝试三次，带退避和抖动。工单写入与订单请求不做自动重试。异常时非零退出，失败轮次可能只有部分记录。
- 本实验覆盖单机内的多节点、指定两类故障、受限工具、少量订单和副本替换。Prometheus、PostgreSQL、模型运行器与共享目录仍有单点。没有验证物理机或可用区失效、数据库切主、JetStream 丢失多数派、生产容量或开放域诊断准确率。

## 单链路组件测试

在新建的单节点 kind 集群测试只读订单服务。每次只抽一个依赖，写入只能涉及本轮命名空间内的路由配置。要求本机有 Docker Desktop、Docker Model Runner、Go、BuildKit、kind、kubectl、OpenSSL 和 Python 3.9+，已缓存 Go 依赖、Go 基础镜像、`kindest/node:v1.35.0`、`python:3.12-slim` 与 Qwen 模型。模型套接字默认使用 macOS Docker Desktop 的路径。

```sh
go test -race -tags kube_blind -run '^TestBlind' ./plugins/sre
scripts/release/package-harness.sh local.test/sre-blind:lab
python3 -B scripts/blind/run.py local.test/sre-blind:lab .tmp/blind-01
```

每轮使用新输出目录。仅连接本地 Docker，显式使用临时 kubeconfig，结束时删除本轮集群与凭据。指定的主服务镜像由调用者管理。不要指定生产凭据。本测试不接入已有集群。若进程被强制终止，先核对日志和 `kind get clusters`，仅对属于本轮的随机集群名执行 `kind delete cluster --name <name>`。

## 实验边界

- 注入器用随机数选出 inventory 或 pricing，在日志中先输出带随机盐的 SHA-256 承诺，再把选中 Service 的 selector 指向没有 Pod 的标签。两个主服务和一个备用服务使用独立 Pod。模型只能看到真实的可用性探测。保留弃权选项。全健康、同时失败、备用不可用、选错或弃权均不能发起止损。
- 带构建标签的测试在本机连接独立 SQLite，驱动实际 Work 编排、Action 策略、Kubernetes 执行器、实验与整改生命周期。Run 端口调用本地 Qwen，按限定选项解析模型提案。没有经过主服务 HTTP 入口、通用模型工具循环和消息队列。主服务 Helm 部署由 `scripts/release/check-chart.sh --kind-local` 独立检查。
- 两个观察器运行主镜像里的 `/harness-observer`。每个观察器限定单一字段和目标 UID。六个独立 Pod 运行三种路由策略。隔离实验和请求级重放通过无可用端点的独立 Service 重现同类故障。模拟订单的历史查询接口只读真实请求记录，提供观察器需要的单序列查询契约。没有部署完整 Prometheus。
- 独立实验策略检查限定授权、工单、意图、目标版本与对照证据。每次变更通过 `DecideReviewed` 在事务内记录审批并唤醒工单。执行身份只能读取和修改本轮 routes ConfigMap，策略进一步限定到单字段的合法转换。审批身份是自动实验策略，无人工签字。
- 每 5 秒复查一次，要求连续稳定 12 秒。止损后仍保持故障，交叉顺序验证原配置和止损配置。确认受测路径的因果作用后，生命周期创建整改工单。注入器恢复服务端点，备用路径继续承担请求。整改须通过故障和健康两种条件下的预检、真实写入、金丝雀重放与业务稳定期。最后再次断开同一 Service 再恢复，全程核对响应正文和配置版本。

`report.json` 含随机盐、抽签结果、各阶段独立样本及总结果。承诺等于 `sha256((nonce + draw).encode()).hexdigest()`。`incident.json` 和 `correction.json` 仅在对应工单通过后生成。任一检查失败均以非零状态退出。证据仅覆盖本轮固定请求、受控故障及小流量环境，不能用于推断生产容量、集群高可用或通用模型诊断准确率。
