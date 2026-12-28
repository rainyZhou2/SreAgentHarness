# 本地 Kubernetes 故障盲测

## Helm 主服务并发验收

在仓库根目录运行。需要本地 Docker Desktop 和 Model Runner、Helm、kind、kubectl、OpenSSL、Python 3.9+、Go 和 BuildKit。预先在本机缓存 Go 模块、构建用的 Go 镜像、`kindest/node:v1.35.0`、`python:3.12-slim`、`postgres:17-alpine`、`nats:2.11-alpine`，以及 `ai/qwen2.5:1.5B-F16` 和 `ai/qwen2.5:0.5B-F16`。集群内需能访问本机 `model-runner.docker.internal:80/engines/v1`。仅适用于受信任的单机实验环境，PostgreSQL、JetStream 和模型运行器使用隔离网络内的明文协议。

```sh
python3 -B -m unittest discover -s scripts/blind
scripts/release/package-harness.sh local.test/sre-blind:lab
python3 -B scripts/blind/distributed.py local.test/sre-blind:lab .tmp/helm-blind-01 --rounds 2
```

默认两轮，可指定 1 到 10 轮。每轮新建独立的单节点 kind 集群、临时 kubeconfig、凭据、存储卷与两条订单链路。指定全新的输出目录。只使用脚本创建的上下文，退出时回收本轮集群和临时文件。进程被强制终止时按下文检查遗留资源。测试不会连接已有 Kubernetes 集群，也不会推送镜像。

1. 在 `runtime` 中安装仓库里的主服务 Chart，执行迁移，启动一个 API、一个 Scheduler、两个单并发 Worker。分别启动 PostgreSQL 和开启 JetStream 的 NATS。主服务身份只能修改 `blind` 下两份受测路由 ConfigMap，还具有采集拓扑所需的只读权限。注入器只改依赖 Service 的 selector。
2. 每轮随机分配 inventory 和 pricing 两种故障，分别公布带盐承诺。两条链路在基线和故障检查处同步，确认各自 20 个真实订单失败后并发 `POST /api/works`，复用幂等键验证不重复创建。调用身份只有 operator 和 viewer。整改由服务端创建，驱动不提交审批、证据或验收结论。
3. Worker 通过模型网关发起请求。实验适配器将受限任务和实时探测编码为选择题，调用本机 Qwen 1.5B，转换为 `submit_conclusion`。选错、弃权、状态异常都不能产生可执行提案。Qwen 0.5B 独立评估实测成功数和总数。服务端继续校验范围、版本、候选实验及审批绑定。适配器没有抽签结果、集群写权限或审批身份。指标查询从真实订单历史计算两秒滑窗错误率，无样本时留空。
4. 保持主依赖离线，核对备用订单和两组反向顺序实验，要求四个独立 Pod。恢复依赖后验证自动回切整改。每 5 秒复查，稳定期 20 秒，自动验收超时 105 秒。若生命周期已关闭，同代自动验收会被拦截。人工重试须显式发起新验证并采集新证据。最后两侧再次同时断开同一依赖并恢复，验证订单正文、备用、回切和配置版本不变。

每轮输出 `round-N.json`。检查 `passed`、`image_id`、`workers`、`executions`、`model_calls`、`before` 和 `after`。每条链路的 `lanes` 数据包含抽签承诺 `sha256((nonce + key).encode()).hexdigest()`、订单样本、配置版本、动作、评审、复现和验收记录。驱动比对 Work API 和 PostgreSQL 中的 Run、Step、模型请求、Worker Pod，并要求两个 JetStream 持久消费者的序号和确认位置均推进。消息指标是集群内的汇总计数，不能证明每条消息只消费一次。管理 API 与 JetStream 的只读查询遇到连接中断、超时或 HTTP 502、503、504 时最多尝试三次，带退避与抖动，并在标准输出记录。工单 POST 不自动重试，订单错误不重试。异常时非零退出，未通过的轮次可能仅有部分记录。

这些结果只覆盖预设故障、受限模型选项、单节点和小流量。没有部署完整 Prometheus，没有验证任意根因发现、生产容量、多节点高可用或跨节点故障切换。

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
