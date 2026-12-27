# Kubernetes 服务与基础设施拓扑

`sre` 扩展的 `kubernetes/topology` 采集器可从 Service 和 EndpointSlice 发现后端，沿 Pod 的控制器引用核对 ReplicaSet 和 Deployment，再关联调度节点。发现流程只发送 GET 请求。拓扑用于定位相关资源，不能证明流量已经到达、服务之间存在调用或某个节点导致故障。

## 启用与权限

将下列字段合并到对应租户的扩展配置，保留原有认证、地址与其他配置。默认 `discover_services=false`，沿用 Deployment 模板标签和 `service_label`，无需新增 RBAC。

```json
{
  "tenant": "acme",
  "kubernetes": {
    "in_cluster": true,
    "namespaces": ["prod"],
    "discover_services": true,
    "collect_every": "30s",
    "max_pods": 2000
  }
}
```

沿用集群级 Node 及每个允许命名空间内 Pod、Deployment、ReplicaSet 的 list 权限。在各命名空间的只读 Role 中追加以下规则，绑定给实际采集身份。使用 impersonation 时还需配置受限的后台采集主体。Node 是集群级资源，只应将集群视图授权给可见这些节点的租户。资源引用不含集群标识，同一租户请只接入一个集群。

```yaml
rules:
  - apiGroups: [""]
    resources: ["services"]
    verbs: ["list"]
  - apiGroups: ["discovery.k8s.io"]
    resources: ["endpointslices"]
    verbs: ["list"]
```

启用后每个命名空间每轮增加两类分页请求。每页请求 500 项，每类最多 100 页，默认单次响应上限 8 MiB。节点上限 5000，每个命名空间最多 2000 个 Deployment、10000 个 ReplicaSet、2000 个 Service、2000 个 EndpointSlice 和 20000 条端点记录，Pod 上限由 `max_pods` 控制。整轮读取时限取采集周期与 30 秒中的较小值。

## 查询与判读

使用该租户的 viewer 权限调用 `POST /api/world/snapshots/query`，请求体如下。查询沿关系双向展开，若 `truncated=true`，缩小查询范围后再判断。

```json
{"subjects":["service://prod/public"],"depth":2,"max_nodes":100,"max_age":"90s"}
```

| 关系或事实 | 语义 |
| --- | --- |
| Service → `backed_by` → Pod | EndpointSlice 的服务标签与 Service 控制器名称、UID 一致，端点指向同命名空间、同 UID 的活跃 Pod。要求明确 ready、未终止、未明确停止 serving。开启 publishNotReadyAddresses 的服务还要求明确 serving |
| Deployment → `owns` → Pod | 两级控制器的名称和 UID 都匹配同轮对象。其他工作负载仍可作为 Pod 展示，不推断 Deployment |
| Service → `deployed_as` → Deployment | 通过已确认的后端及其归属派生。多个部署分别展示，使用关系查询，不再生成基于标签的单值 deployment 事实 |
| Pod → `runs_on` → Node | spec.nodeName 匹配同轮可见的活跃节点 |
| `ready_backends` | 按 Pod 去重的已确认就绪后端数。重复记录状态冲突时排除该 Pod |
| `endpoint_coverage` | complete 表示所见端点记录可判读，partial 表示存在无法核验的归属、目标或状态，external 表示 ExternalName。partial 或 external 时不能由计数为零推断无后端 |

不同类型的列表可能来自不同时间点。标签猜测、跨命名空间目标、缺少 UID、仅有 IP 的端点均不能建立已验证的后端边。覆盖度只针对端点记录，Deployment 归属和节点可见性须另查。

## 故障处理与回退

- 检查 `GET /api/world/collectors` 中的 `kubernetes/topology`。任一列表被拒绝、超时、解码失败、超过上限、分页版本变化、游标循环或对象身份错误，整轮读取失败，采集器不提交本轮数据。检查 RBAC、负载和响应限制。持久化阶段沿用 SDK 的逐条写入，存储故障可能导致部分写入，需等下一轮成功再核验。
- 新模式下的关系及两项服务事实有效期为三个采集周期。连续观测会续期，成功轮次中消失的关系由同一进程撤回，重启后未重现的有期限关系在截止时失效。过期事实仍可见，需核对快照的 `stale` 和 `missing`。实体身份单独保存，不足以证明资源仍存在。
- 关闭开关并重启可恢复原来的标签模式，无需数据库迁移。升级前已有的无期限标签关系若从未被新采集器重见，无法仅靠进程内差异自动清除。升级期间请以新鲜的 `backed_by` 和 `owns` 路径为准。避免多个副本对同一租户采用不同周期或模式。
- 本地验证可执行 `go test -race ./plugins/sre ./internal/store/cpsql -run 'TestKubernetesServiceTopology|TestWorldTopology'`。存储测试在配置隔离的 `HARNESS_PG_TEST_URL` 时同时运行 PostgreSQL。上线前请在目标只读环境核对实际列表、身份与分页负载。
