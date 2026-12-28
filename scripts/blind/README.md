# 本地 Kubernetes 故障盲测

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
