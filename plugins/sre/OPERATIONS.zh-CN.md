# 推理容量验收与处置

在仓库根目录执行。前两种模式使用本机 HTTP 测试服务，不读取 kubeconfig。脚本在任意检查失败时返回非零状态。

| 命令 | 检查内容 |
| --- | --- |
| `scripts/inference-acceptance.sh` | SQLite、Go 竞态检测、SGLang 和 vLLM 指标响应、GPU 碎片与 MIG、HPA、分池补偿、切流及 WorkBench 事故回归 |
| `scripts/inference-acceptance.sh --postgres-local` | 使用本机 pg_config 定位 initdb 和 pg_ctl，在私有临时目录通过 Unix 套接字运行 PostgreSQL，复测并发预留、优先级、释放和对账。以普通用户运行 |
| `scripts/inference-acceptance.sh --live-readonly /absolute/path/to/sre.json` | 仅在指定环境获准后使用。读取独立的 SRE 插件 JSON 配置，检查每个推理服务的流量、延迟、分池队列、GPU 余量和可选切流策略。只执行读取和预检，不发出写请求。没有真实负载或没有新增副本空间时验收失败 |

只读入口使用 `kubernetes`、`ai_infra` 和可选的 `traffic` 段。凭证通过现有的 token_file 或环境变量引用，避免提交到版本库。需要覆盖两款引擎时，在 `ai_infra.inference` 中分别配置 `sglang` 和 `vllm`。只读验收无法验证实际调度、模型加载、故障注入或流量收敛。

## 启用分池扩容

1. 先停止旧版本的分池和切流派发，核对未结预留，应用 0047 迁移，再统一升级派发实例。多副本需使用同一个 PostgreSQL 控制库。旧版本不会参与新增容量锁。
2. Kubernetes 只读身份需要 get 指定 Deployment 和 kube-system Namespace，list 全集群 Nodes 和 Pods，以及 list 目标命名空间的 autoscaling/v2 HPA。查询历史版本还需要 list ReplicaSets。切流预检需要 get 对应 VirtualService。仅向执行身份授予受管对象所需的 patch Deployment 或 update VirtualService 权限。
3. 确认副本控制权已移交，Deployment 注解为 `sre-harness.io/replica-owner=sre-harness`。HPA、外部 scale 管理器、未收敛的发布和不匹配的回执会阻止变更。发生漂移时先核对动作与集群审计，确认当前期望副本及唯一控制者后再由维护人员处理旧回执。
4. Pod 模板使用 `nvidia.com/gpu` 或具体 `nvidia.com/mig-*` 资源，数量与 `gpus_per_replica` 一致。通过 nodeSelector 的 `sre-harness.io/pool` 和 `nvidia.com/gpu.product` 划分资源池与型号，缺省维度使用通配范围。DCGM 数据源应限定在该 Kubernetes 集群，闲置设备要求 pod 标签为空，MIG 数据需要 GPU_I_PROFILE。拒绝过期或不完整的读数。
5. 在 prefill 或 decode 下设置 `max_pending_gpus` 限制租户在该范围内未结的 GPU 数。设置 `cooldown` 控制连续扩缩容间隔，默认 2 分钟。相同范围应使用一致的额度。控制库按节点记录预留，实际绑定由 Kubernetes 决定。其他调度器、调度插件、存储拓扑和外部写入仍可能改变结果。

## 诊断与恢复

`inference.diagnose` 的 plans 按预检和风险排序。使用压测所得的 `rps_per_replica`、`tokens_per_second_per_replica` 和期望清空队列的 `drain_seconds`（默认 60 秒）。副本建议受 max_step 和 max_replicas 约束。未配置吞吐参数时只建议增加一个副本。首 Token 时间估计仅将排队部分按副本数等比例缩短，不包含预热、网络和流量突变。预测不参与授权。

按需设置高于服务 SLO 的 `rollback_ttft_seconds`。副本收敛后等待 5 分钟，再检查约 1 分钟的 TTFT 和有效请求量。仅在持续超过执行前基线及阈值时建议恢复。恢复需要新审批、匹配的版本和回执，并重新通过队列检查。预留保持到结果确认。通过 `GET /api/quotas` 查看 budget_incidents。Operator 可调用 `POST /api/actions/{id}/reconcile` 重新检查，Approver 在独立确认结果后可用 `POST /api/actions/{id}/resolve` 处置未决动作。禁止按超时直接释放。

## 异地切流

先在网格中建立实际的跨集群路由。下列 traffic 配置片段将一个命名的 HTTP 路由绑定到两个不同的 host，不支持 subset。受保护的 VirtualService 只允许向目标侧增加权重，回切需另行评估本地容量及变更策略。对每条受保护路由沿用原有的目标范围、审批和版本检查。

```json
{
  "max_step": 20,
  "failover": {
    "virtualservice://prod/chat": {
      "service": "service://prod/chat",
      "route": "primary",
      "from": "chat-east",
      "to": "chat-west",
      "cluster": "west",
      "remote_service": "chat",
      "peak_rps": 200,
      "step": 10
    }
  }
}
```

在 ai_infra 的 Prometheus 中提供以下单值序列。各序列必须在最近两分钟内更新。跨租户使用相同的 cluster 和 remote_service 标识同一份真实余量。

- `harness_failover_ready{cluster="west",service="chat"}` 等于 1 时目标可接流。
- `harness_failover_headroom_rps{cluster="west",service="chat"}` 表示目标满足 SLO 后剩余的请求吞吐，需计入已经迁移的流量。
- `harness_route_requests_per_second{service="service://prod/chat",route="primary"}` 表示路由总请求速率。超过 peak_rps 时拒绝切流。

按峰值乘以新增权重比例向上取整预留 RPS。写入前重新检查，写入后检查权重、健康状态和更新的观测时间。Work 仍需通过业务恢复目标。
