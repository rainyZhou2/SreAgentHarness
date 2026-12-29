# 三虚拟机故障验收

适用环境为 Apple Silicon、Virtualization.framework、Lima 2.3.2 和 Docker Model Runner。三台独立 Ubuntu 虚拟机各使用 3 个虚拟 CPU、3500 MiB 内存和 9 GiB 稀疏磁盘。每台同时运行 K3s server、etcd 和一份 JetStream，跨节点分散 API、调度器和执行器。内核启动 ID、机器 ID、Kubernetes Node UID 必须与本次创建的三台虚拟机一致。宿主机、电源、虚拟交换网络、本地模型服务和共享制品目录仍是共同故障点。

## 准备

在空闲且有充足内存和磁盘的验收机上准备 Go、limactl、kubectl、helm、openssl、Python 3.9+。先按仓库 Dockerfile 构建本地 ARM64 镜像，使用 `local.test/` 下固定标签。模型服务须已有 `ai/qwen2.5:1.5B-F16` 和 `ai/qwen2.5:0.5B-F16`。确保回环端口 16443 至 16445 空闲。

在受控目录中放入以下文件。先独立验证发布方签名或校验值，记录实际镜像 ID 和源码提交，封存后再启动实验。

| 文件 | 内容 |
| --- | --- |
| guest.raw.gz | Ubuntu 24.04 ARM64，含 Docker 的 Colima minimal cloud 镜像，须有 iptables |
| k3s | K3s v1.33.6+k3s1 的 k3s-arm64 |
| images.tar.zst | 同版本 k3s-airgap-images-arm64.tar.zst |
| bundle.tar | 经 `docker image save --platform linux/arm64` 导出的应用镜像及下方四个依赖 |
| sha256.json | 上述四个文件名到小写 SHA-256 十六进制摘要的 JSON 对象 |

```sh
docker image save --platform linux/arm64 -o "$INPUTS/bundle.tar" "$IMAGE" python:3.12-slim postgres:17-alpine nats:2.11-alpine prom/prometheus:v3.5.0
python3 -B scripts/blind/virtual.py "$IMAGE" "$INPUTS" "$NEW_OUTPUT"
```

每轮使用新的私有 Lima 目录和 kubeconfig，禁止复用已有业务集群。脚本只在这些来宾中注入故障，凭据不会写入结果目录。模型代理仅绑定本机回环，通过私网网关使用临时 TLS 证书和随机令牌。仅允许固定模型、单条用户输入及固定输出上限。仅用脱敏的隔离流量。宿主机的输入挂载只读，单独为本次实验创建可写的共享制品目录。

## 验证和恢复

1. 并行提交东西两条真实结账链路的故障。模型须自主查询指标，生成处置，独立复核后由执行器真实修改测试 ConfigMap。检查冲突、丢样、目标版本、切回和复发。在模型发送前终止持有租约的容器，检查代次、接管、旧占款释放和消息重投。另核对两台 API 上相同幂等键的受理结果。
2. 在三台来宾上绑定到已核对身份和 IP 的 NATS Pod 网络命名空间，仅断开和拒绝集群路由端口的连接。验证三端路由归零，独立三副本流失去确认且客户端仍可连接。移除规则，以原消息 ID 重新提交未知结果并校验顺序、内容和唯一性。核验业务两流和消费者的复制状态及确认位置。
3. 在另一台虚拟机执行 PostgreSQL 物理基础备份，等待同步复制。用旧客户端先提交一笔探针事务，禁止旧角色新登录并终止存量连接，核对写入探针、WAL 回放和业务摘要。强制停止主库所在虚拟机，只有虚拟化层确认断电且备库仍只读才允许提升。切换 Service，恢复运行角色登录，确认新写、两节点控制面和存活 API 上的各工单。老节点不重新入网。此项是有计划的带隔离切主，不能证明任意网络分区时的自动选主或异地回切。
4. 正常退出会销毁本次虚拟机和临时凭据。进程被强制终止后，核对被中断实验的私有目录、`machines.json` 和来宾身份，仅对该目录设置 `LIMA_HOME=<实验目录>/lm`，逐个检查、停止并销毁本次来宾。禁止将旧主带回已提升的集群。

`result.json` 保存本轮通过的步骤及失败前证据。结果仅对应这一轮，缺少故障触发、审计、计时精度或独立签收时不能扩大生产权限。完整发布仍须在独立故障域复核存储、模型、监控、跨地域隔离和容量目标。
