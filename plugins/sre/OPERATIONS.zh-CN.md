# 推理容量验收与处置

在仓库根目录执行。前两种模式使用本机 HTTP 测试服务，不读取 kubeconfig。脚本在任意检查失败时返回非零状态。

| 命令 | 检查内容 |
| --- | --- |
| `scripts/inference-acceptance.sh` | SQLite、Go 竞态检测、SGLang 和 vLLM 指标响应、GPU 碎片与 MIG、HPA、分池补偿、切流及 WorkBench 事故回归 |
| `scripts/inference-acceptance.sh --postgres-local` | 使用本机 pg_config 定位 initdb 和 pg_ctl，在私有临时目录通过 Unix 套接字运行 PostgreSQL，复测并发预留、优先级、释放和对账。以普通用户运行 |
| `scripts/inference-acceptance.sh --live-readonly /absolute/path/to/sre.json` | 仅在指定环境获准后使用。读取独立的 SRE 插件 JSON 配置，检查每个推理服务的流量、延迟、分池队列、GPU 余量和可选切流策略。只执行读取和预检，不发出写请求。没有真实负载或没有新增副本空间时验收失败 |

只读入口使用 `kubernetes`、`ai_infra` 和可选的 `traffic` 段。凭证通过现有的 token_file 或环境变量引用，避免提交到版本库。需要覆盖两款引擎时，在 `ai_infra.inference` 中分别配置 `sglang` 和 `vllm`。只读验收无法验证实际调度、模型加载、故障注入或流量收敛。

配置入口验收时，全局 `selector` 必须限定服务。分区选择器和全局条件同时生效。`target_ref` 标识分区观测对象，查询仍使用声明分区的服务配置。同一目标和分区 ID 只能由一个服务声明。总请求、达标请求、用户取消须使用不同计数器。配置了取消指标后，无取消也需持续上报零值。预检和执行前按同一时间点检查所有必选分区，恢复窗口内每个采样点都检查原始计数器是否在最近一分钟内更新。缺少计数器时先修复采集。

## 启用分池扩容

1. 先停止旧版本的分池和切流派发，核对未结预留，按[团队数据库升级步骤](../../docs/reference.zh-CN.md#postgresql-运行时回滚)校验数据库基线，再统一升级派发实例。多副本需使用同一个 PostgreSQL 控制库。禁止混用旧派发实例。
2. Kubernetes 只读身份需要 get 指定 Deployment 和 kube-system Namespace，list 全集群 Nodes 和 Pods，以及 list 目标命名空间的 autoscaling/v2 HPA。查询历史版本或启用副本生命周期采集时，还需要 list 目标命名空间的 ReplicaSets。切流预检需要 get 对应 VirtualService。仅向执行身份授予受管对象所需的 patch Deployment 或 update VirtualService 权限。
3. 确认副本控制权已移交，Deployment 注解为 `sre-harness.io/replica-owner=sre-harness`。HPA、外部 scale 管理器、未收敛的发布和不匹配的回执会阻止变更。发生漂移时先核对动作与集群审计，确认当前期望副本及唯一控制者后再由维护人员处理旧回执。
4. Pod 模板使用 `nvidia.com/gpu` 或具体 `nvidia.com/mig-*` 资源，数量与 `gpus_per_replica` 一致。通过 nodeSelector 的 `sre-harness.io/pool` 和 `nvidia.com/gpu.product` 划分资源池与型号，缺省维度使用通配范围。预检按节点计算 `floor(min(调度余量, 已确认健康空闲的同型设备数) / 单副本卡数)`，再汇总完整副本。普通扩容在审批后和派发前均要求目标池队列达到 `queue_limit`，采集缺失或积压已回落时停止派发。恢复原副本数的补偿动作单独审批。
5. 在 prefill 或 decode 下设置 `max_pending_gpus` 限制租户在该范围内未结的 GPU 数。设置 `cooldown` 控制连续扩缩容间隔，默认 2 分钟。相同范围应使用一致的额度。控制库按节点记录预留，实际绑定由 Kubernetes 决定。其他调度器、调度插件、存储拓扑和外部写入仍可能改变结果。
6. 如需并行启用止损与只读根因调查，在 `ai_infra` 中设置 `"parallel_incident": true`。配置 `tpot_slo_seconds` 或 `stream_break_slo_ratio`（需同时指定 `metrics.stream_breaks`）后，系统会在首 Token 正常但流式输出劣化或中断时触发独立事故事件并纳入恢复目标。配置 `ingress` 段可启用网关有效请求分母的达标率验收（默认 `"mode": "shadow"` 对照旧判定，`"enforce"` 升为主判定并支持分层 `strata`）。
7. 可选启用 `kubesentinel` 段将指定 Deployment 的扩容委托给独立的 KubeSentinel Operator（创建带确定性名称、幂等键与请求摘要的 `ActionRequest`，并在 `wait_timeout` 内核验真实写入回执）。如需长期等待外部审批而不占用 Worker，可配置 `durable_approval_timeout`（最长 24 小时）：请求受理后立即释放 Worker，按周期执行只读 `Inspect` 并在进程重启后继续等待，任务取消时通过 `CancelExternal` 撤回未生效请求。已委托目标自动关闭 Harness 直连 `deployment.scale`，超时或断联仅进入 `EFFECT_UNKNOWN` / `MANUAL_RECOVERY` 只读对账或转人工，绝不切换回直写。
8. 分别核对 Deployment 回执、副本接流和服务恢复。审批卡通过 `GET /api/actions/{id}/approval-card` 展示目标版本、字段级 Diff、数据来源（`server_dry_run` 或 `local_computed`）、预计影响、回退前提与验证窗口。

### 直写扩容的设备证据

`serving.scale_prefill` 和 `serving.scale_decode` 从执行器版本 6 起要求逐设备清单。升级前先用只读验收检查标签和权限，升级后重新申请未执行的审批。回退前停写并对账，防止旧实例通过全局空卡数放行。KubeSentinel 委托路径未使用这一检查。

在受信任的采集端将设备插件清单、健康状态、分配记录与 `DCGM_FI_DEV_GPU_UTIL` 对齐。下表为插件读取的附加契约，原生 DCGM 未必提供这些字段。不要以静态标签填充健康或分配状态，也不要用零利用率推断空闲。

| 标签 | 约束 |
| --- | --- |
| `cluster_uid`、`node_uid`、`Hostname` | 分别匹配 kube-system Namespace UID、Node UID 和节点名。节点名也可使用 `node` 或 `kubernetes_node`，同时存在的标签须一致 |
| `gpu`、`UUID` | 节点内十进制槽位和 `GPU-` 开头的物理卡 UUID。相同设备的重复记录只算一次，身份冲突拒绝派发 |
| `health`、`allocation`、`pod_uid` | 健康取 `healthy` 或 `unhealthy`，分配取 `free` 或 `allocated`。仅健康空闲且没有 Pod 或容器绑定的设备可用。Kubernetes 已请求的设备须逐 Pod UID 核对数量 |
| MIG 专有字段 | 每个实例提供 `GPU_I_PROFILE`、`GPU_I_ID`、`GPU_CI_ID`、`instance_uuid`（以 `MIG-` 开头）和 `layout_generation`。GI、CI 和布局代次为规范十进制整数。采集端持久化布局代次并在重建时递增。整卡与切片不能共用同一个父卡计量 |

每个候选节点的目标类型设备数须与 Kubernetes allocatable 一致。每条候选样本最多两分钟，Prometheus 部分响应、缺失清单和不一致的绑定会拒绝操作。首先核查设备插件、采集时钟及标签，再重新预检。已证明的容量不足进入额度等待。审批摘要覆盖候选节点、目标设备身份、分配状态及布局，变化后需要重做计划。当前实现使用有界 LIST 和单次 Prometheus 求值，外部调度仍可能在读写间改变绑定。

### 可选副本证据

服务配置 `metrics.replica_lifecycle` 指向由引擎、路由日志和有效输出观测生成的时序指标名。配置后，扩容前通过 ReplicaSet、Deployment 控制者 UID 固定原 Pod UID 集合摘要。回执核对时要求原集合仍在，新增 Pod 由相同 Deployment 控制，DCGM 分配记录带有 `namespace`、`pod`、`pod_uid` 和与 Kubernetes 完全一致的 `container_id`。同名 Pod 或重启前容器的数据不能沿用。

该指标每个字段返回一条序列，标签为 `cluster_uid`、`namespace`、`deployment_uid`、`pool`（prefill 或 decode）、`pod_uid`、`container_id` 和 `field`。采样最多一分钟。不要将请求 ID 写入标签。

- 时间字段使用 Unix 秒。`model_loaded_at` 为引擎加载完成，`model_probed_at` 为指定模型版本最小探针成功，探针流量必须剔除。Prefill 提供 `first_kv_handoff_at`，Decode 提供 `first_response_at`，均要求路由与实际处理成功，`stable_at` 表示副本持续达标。
- `traffic_from`、`traffic_through` 界定连续完整的路由覆盖区间。对应该区间的 `routed_requests`、`served_requests`、`timed_out_requests` 为非负整数，零值也须显式上报。只有覆盖模型加载至三分钟就绪期限且路由计数为零，才判为 `no_traffic_routed`。
- 检查时无法证明的副本标为 `insufficient_evidence`，计入 `unknown` 和保守的 `late_or_failed_rate`。缺配置时也保留未知。报告反映 Inspect 当次快照，独立客户端的分层业务验收、真实硬件绑定及长期恢复还需另行核实。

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

## 请求级诊断

在已有的 SRE 插件配置中加入下列字段。每个服务必须在 `ai_infra.inference` 中注册。使用仅可读取该租户的 eTrace 查询端点与凭证。服务、命名空间和作业由部署配置固定，调用方只能选择已授权服务。

```json
{
  "tenant": "prod-team",
  "etrace": {
    "url": "https://etrace.internal",
    "token_env": "ETRACE_READ_TOKEN",
    "services": {
      "service://prod/chat": {"service": "chat", "job_id": "chat-serving", "namespace": "prod"}
    }
  }
}
```

启用后，允许调用只读工具 `inference.trace` 的任务可以传入 `service`、32 位小写十六进制 `trace_id` 和 RFC 3339 时间 `from`、`to`，窗口最长一小时。已有诊断时可附加 `diagnosis_id`。工具只读取 offcpu 和指定版本的诊断图，不启动探针。

推理侧需在 span 中写入 `request.id`、`batch.id` 和 `inference.phase`，用于关联调度、KV、prefill 和 decode。要追踪语义依赖，还需由埋点写入目标事件的 `etrace.source_instance` 和十进制 `etrace.sequence`。没有唯一绑定、时间校准缺失、观测不完整或依赖区间重叠时，相关观测只计为 correlation。只有匹配 span 内有证据引用、时序明确的 SEMANTIC 边才计为 semantic_dependency。主机等待时间不能代替 GPU 执行时间。根因仍由独立的证据裁决流程判断。

## 值班交接

在默认桌面工作台打开事故详情，刷新后对照快照时间、Work ID 和轮次交接。也可用 `GET /api/works/{id}/view` 读取 `incident`。交接清单覆盖父事故和直接子任务的操作，以及直接关联的改进项。配置 `work.incident_policies` 后，在事故指挥面板认领、提出交接和签收。无匹配策略时沿用现有值班系统。

1. 先看 `handoff.incomplete` 和 `checks`。出现 `READ_FULL_HISTORY` 时，按操作 ID、子任务和次生事故查原始记录。父操作或子操作列表各达到 500 条、次生事故超过 100 条都可能触发此提示。关联复盘和跟进记录超过 200 条时整个视图拒绝返回部分结论。
2. 遇到 `RECONCILE_EFFECT`，到清单指向的 Work 核对操作、目标版本和外部实际状态。结果未知时避免重试。取消和重开都可能留下未决操作。审批仍需使用原操作的权限和意图哈希。
3. 分别说明影响是否停止、父事故是否通过稳定窗口、根因证据是否有冲突、复盘是否已审核。恢复证据不足时核对入口流量、数据新鲜度、采集错误和分区覆盖。人工确认不能作为机器恢复证据。
4. 按 `follow_ups` 检查负责人、截止时间、失败和取消的改进项，再约定下次更新。默认复盘创建键按事故轮次区分。自定义幂等键由调用者按轮次管理。无轮次标记的历史子任务与复盘只归入首轮，跨版本重开后应人工核对旧记录。

5. 监看 `incident.escalated`。超时交接不移交责任，核对 `duty.escalate_to` 后由原负责人重新发起。指挥官或沟通人更新通报期限。相同策略下重新规划保留已认领角色并使未签收提议、旧通知授权失效。重开后重新认领。策略摘要变化会拒绝沿用旧授权，切换策略前应暂停通报，核对交接与未决回执，再按新轮次重新认领。

**通报投递。** `relay_url` 只接受符合网络策略的 HTTPS 地址，不允许凭据、查询串、片段和重定向。每个策略指向已固定接收范围的中继。中继只接收 `POST` 的 `{"message":"…"}` 和持久化的 `Idempotency-Key`。接收方需按该键持久去重，保留时间覆盖故障、恢复和重放窗口。先在隔离环境确认相同键重放返回成功且只发布一次。未验证去重时不配置中继。

- `draft` 由指挥官或沟通人生成。第二人按草稿 ID 明确授权。`retract` 可以撤回草稿和待发送项。发送前在领取事务中复查权限撤销记录。已开始的外部调用无法撤回。交接或停机前先核对在途状态。
- 调度器按到期时间每轮最多扫描 50 项，每次调用限时 5 秒，领取租约 30 秒。网络不确定、408、429 和 5xx 采用带抖动的指数退避，每条最多尝试 4 次。2xx 表示中继已接受。查看 `harness_incident_duty_total`、`incident.notice_*` 和 `duty.notice`，按通知 ID 查询中继回执。
- `unknown` 会阻止新草稿。由具备审批权的另一位操作员核对结果，使用 `resolve_notice`、`ref` 和 `resolution`（`delivered` 或 `failed`）记录结论。确认未送达后才创建新草稿，重新授权。关闭事故后自动重试停止，最后一次投递的成功回执仍可结清记录。相同策略下重新规划或重开会保留待核对状态，变更服务或策略前须先核对。看到 `RECONCILE_NOTICE` 时按当前版本、轮次和原通知 ID 记录结论。此操作不会重开事故或授权重发。

## 事故复核与推荐

向 `POST /api/works/{id}/improvements` 显式提交 1 至 20 项 `items`。省略字段按复盘报告生成，空数组和 `null` 会被拒绝。同一来源、轮次的标题仅大小写不同且其他参数相同时复用原回执。重新指派不改变已有机器验收条件。

1. Viewer 读取 `GET /api/works/{id}/experience`。使用根任务 ID，最多覆盖 32 个任务。响应包含假设和引用、动作、指标窗口、成本、恢复结果以及四维分离的 `attribution`（分别报告变更是否生效、用户是否恢复、基于实际就绪时刻 `ready_since` 的动作贡献判定、以及根因裁决）。仅当单个动作确认生效、没有未决效果、同一目标的观测窗口分居执行时刻两侧时，才给出执行后减执行前的差值。新副本就绪晚于用户指标恢复时，先前好转不计为扩容贡献。工具产物最多读取 16 个 Run、返回 64 条观测，校验失败或达到截断条件时检查 `observations_partial`。
2. Approver 通过 `POST /api/works/{id}/experience/review` 提交复核。复制最新 `fingerprint`，将 `review_seq` 填入 `expected_review_seq`，首次填 0。提供该根任务中有效、未被替代且来源非 Run 的 `evidence_id`。根因复核不能复用原假设引用的证据。相同身份重试相同请求返回原序号，并发冲突返回 409，需重新读取后复核。多个实例共用控制库中的事件账本。证据快照改变后 `review_stale` 为真，旧复核退出统计。
3. 每次提交完整复核内容，未知字段留空。可提供 `root_cause_key`（按 evidence.HypothesisKey 规范化根因陈述后的 SHA-256 前 24 位十六进制）、`autonomous`、`unsafe_action_ids` 和 `gpu`。空数组表示已核查全部已生效动作且无不安全动作，缺省表示未核查。GPU 成本用同一窗口的 `baseline_usd_micros`、`actual_usd_micros` 和 `window_seconds`，基线与实测金额以微美元计。
4. Viewer 读取 `GET /api/incident-metrics`。默认按同租户的全部可见事故聚合，可指定 `kind=ai_infra`、`subject` 和 RFC 3339 格式的创建时间下界 `from`。`scope=all` 在只读事务中遍历历史记录，PostgreSQL 采用可重复读，SQLite 使用同一读快照。15 秒超时会终止查询，历史库较大时可缩小时间范围。每组最多展示最近 100 个事故 ID，计数仍覆盖所选范围。传入 `scope=page`、`limit` 或分页游标时保留分页模式，每页最多 50 个根任务。全量模式不能与游标混用。

| 指标 | 样本与口径 |
| --- | --- |
| RCA 准确率 | 已复核根因的事故中，唯一确认的根因与复核一致的比例，未确认计为未命中 |
| 症状起点指标 | `symptom_to_detection_seconds`、`symptom_to_ack_seconds`、`symptom_to_mitigation_seconds`、`symptom_to_sustained_recovery_seconds` 按各自有效区间求平均，分别检查 `samples`。未知时间不补零 |
| MTTR | 从根任务创建到机器验证通过的平均秒数，仅计成功且验证通过的事故 |
| 自动解决率 | 有自动化复核的事故中，经机器验证且复核为自动恢复的比例，人工审批和未决效果阻止自动恢复认定 |
| 不安全动作率 | 已做安全复核的生效动作中，标记为不安全的比例 |
| 回滚率 | 有生效原动作的事故中，发生回滚或补偿的比例 |
| 单次成本 | 根任务和子任务合计的平均 Agent 费用，单位为美元 |
| GPU 节省 | 配对复核样本的平均基线减实际费用，单位为美元，允许负值 |
| 验证恢复率 | 所有有效事故中，成功且满足同代机器目标的比例 |

无样本返回 `value: null` 和 `samples: 0`。推荐按模板版本、服务集合、动作版本和目标分组，要求至少三次安全复核、单一生效原动作、验证恢复率至少 80%。出现回滚、次生事故、未决效果、复核过期或不安全动作时阻止该组推荐，并在 `invalidated_recommendations` 中记录被推翻的方案与触发样本，供下游预授权动作追溯受影响范围。Runbook 召回按租户、资源权限、审批与脱敏标记、适用版本及有效期过滤，过期、已撤回（`REVOKED`）及跨租户条目不召回。读取报表不会产生写操作。

## 基于历史复核的自动执行

默认关闭。先升级全部派发实例并保持配置一致。以下配置片段需替换成经过批准的动作和资源。

```sh
HARNESS_ACTION_ALLOWLIST=serving.scale_prefill
HARNESS_ACTION_SCOPE=deployment://prod/chat-prefill
HARNESS_ACTION_REVIEWED=serving.scale_prefill
```

该列表纳入 G5 预授权治理。不要同时将同一动作配置到常规的 `HARNESS_ACTION_PREAUTHORIZED`，避免撤销历史策略后仍存在普通预授权。关闭时从两份列表一并移除。作用域需逐个列出目标，通配范围无法启用历史授权。

自动执行要求当前根任务显式允许 `production_writes=preauthorized`、有成功目标、当前动作阶段收到本轮调查的允许提案。持续监控、子任务、补偿和人工审批约束沿用原有路径。历史记录不会自行创建任务或复用旧参数。

按最近 90 天、相同租户、任务类型、模板内容及版本、目标集合和成功条件查询。要求相应策略组没有缺失的安全复核，全部纳入的样本经机器验证恢复。至少三个成功样本还需匹配当前动作实现、描述符、风险和参数哈希。无匹配时保留人工审批。命中时将历史摘要及三条支撑记录的事件序号绑定到意图审批记录，派发前复查，数据库认领时再锁定这三条记录核对序号。历史变动、授权撤销、目标漂移或预算不足均不能绕过派发检查。历史查询超时会中止本次尝试。

## 本机容器和在线模型验收

`scripts/inference-acceptance.sh --containers-local` 启动临时 Kind 集群，执行 Docker 与 Kubernetes 四组测试。脚本使用本地 Docker Unix 套接字、单独 kubeconfig 和受限测试身份，退出时删除集群。缺少 kind 时安装 v0.30.0 到临时目录。可用 HARNESS_KIND_IMAGE 和 HARNESS_SANDBOX_TEST_IMAGE 指定本地镜像。

使用本机 Docker Model Runner 时，在仓库根目录运行以下命令。

```sh
docker model pull ai/qwen2.5:0.5B-F16
docker model pull ai/qwen2.5:1.5B-F16
scripts/inference-acceptance.sh --models-local report.json
```

也可指定 OpenAI 兼容的流式接口。将 `HARNESS_BENCH_MODEL_URL` 设为以 /v1 结尾的模型基地址，可选 `HARNESS_BENCH_MODEL_KEY`。远程要求 HTTPS，拒绝重定向。本机 Unix 套接字模式要求回环 URL 和 `HARNESS_BENCH_MODEL_SOCKET` 绝对路径。仅向获准处理该数据的模型发送脱敏后的用例。

```sh
harness work-bench compare bench/cases/008_inference_ttft_queue_saturation.json \
  -variants bench/variants/live-inference.json -live bench/variants/ttft-decision.json -out report.json
```

每个变体在线请求一次，最长 90 秒、最多输出 384 token。当前入口比较单个调查阶段的决策。模型接收任务标题、意图、资源、决策截止时刻内的指标与证据、预先声明的选项，不提供原始答案、预期结果或后续指标。模型可选择编号或 0 放弃，选项参数由用例固定。无效选择或模型错误会令该组失败。任一组未通过用例时返回 1，保留报告。线上仅进行推理，动作、审批和后续指标在隔离的 WorkBench 内回放。推理耗时和 token 用量见 trials[].inference，模拟恢复时间使用用例时钟。自托管接口默认无价格配置，费用字段为零不能视作已核算。

## 多轮模型与 GPU 采样

在 Docker Desktop 准备好上述模型后，使用下面的命令。

```sh
mkdir -p .tmp
scripts/inference-acceptance.sh --multi-turn-local .tmp/turns.json
```

[多轮用例](../../bench/scenarios/ttft-multi-turn.json)在模拟第 30 秒初判，第 3 分钟加入队列证据和该模型自己的初判。最多七轮只读调查和一轮最终决策。各阶段须依次对应模板开头的 Run，截止时间严格递增。仅末轮可提出动作。模型错误停止该组后续请求。模型输出分成独立 Run 回放，审批、动作和指标仍由模拟器处理。报告的 `trials[].turns` 包含每轮的输入输出摘要、Token 用量和真实耗时，`inference` 与最后一次请求重复，统计时只用一份。任一组未达预期，命令会保留报告并返回 1。

在已授权的只读环境中，可在 `--live-readonly` 的配置路径后加入一个尚不存在的报告绝对路径。每项服务采样三轮，间隔至少 15 秒，记录引擎、时刻、延迟、吞吐和分池容量预测。各轮均要求活跃流量、队列指标及扩容预检通过。全部完成才创建文件。`within_latency_slo` 单独反映延迟是否达标。预检不执行真实扩容。详见[评测说明](../../docs/evaluation.md)。

## 时间线与离线回归

设置控制库的只读 HARNESS_DATABASE_URL 后导出时间线。文件包含资源标识、事件摘要、证据哈希和观测，应按事故数据保护。摘要用于发现文件变化，不能验证文件来源。离线播放以根任务创建为零点。

```sh
harness work-bench timeline -tenant "$TENANT" -work "$WORK_ID" -out timeline.json
harness work-bench playback timeline.json -at 15m
```

通过 `work-bench record` 导出单个 Work 的可执行用例，或直接运行仓库用例。每组使用隔离 SQLite 和模拟时钟。第一组作为基线，model 和 strategy 用于标识，实际差异由 runs 中的模型输出和动作提案、faults 中的执行结果和 GPU 预算决定。比较过程不访问在线模型和生产集群。模拟指标由用例定义，无法推算生产收益。

```sh
case_file=bench/cases/008_inference_ttft_queue_saturation.json
harness work-bench compare "$case_file" -variants bench/variants/inference.json -out comparison.json
harness work-bench compare "$case_file" -variants bench/variants/inference-pressure.json -out pressure.json
```

第一条比较命令预期通过。第二条预期退出 1，检查 pressure.json 中容量不足时派发次数为 0、执行结果未知时派发次数为 1。回归校验沿用 WorkBench 硬门禁，额外检查机器验证丢失和模拟总时长增长超过 20%。本地验收脚本覆盖正常比较和压力断言。

## Holdout 评测、只读配置流与分布式训练恢复

离线评测支持按事故批次、时间截断点、地域或版本构建无泄露 Holdout 集，并对 Holdout 用例裁剪截断时刻之后的未来事实与事后证据：

```sh
harness work-bench split bench/cases -by incident_batch -ratio 0.3 -evidence-cutoff 15m -out split.json
harness work-bench report bench/cases -recovery-budget 30m -out report.json
```

`work-bench report` 输出伪恢复比例（单独统计独立评分缺失率）、时间有界真实恢复率（拆分安全阻断、超时与人工接管）、非必要写操作数（拆分健康对照组误改、重复副作用与覆盖更新外部版本）、根因结论可信度（错误确认率、明确结论覆盖率、合理弃权率）以及每万次达标请求成本与 95% 置信区间；传入 `-variants` 时在同一组用例上输出配对实验差异区间。

`sre` 配置新增只读 `config_center`（支持外部配置发布 HTTP 接口 / Webhook 与 Kubernetes `ConfigMap` 键值哈希摘要采集，不落盘原始敏感配置值，提供只读工具 `sre.config_revisions`），并在 `sre.change_correlation` 中支持基于 `peer_subjects` 与历史截断时刻 `as_of` 自动构建未变更对照组（反例对照）。

分布式训练任务可在 `ai_infra.training.jobs` 中配置 `training-recovery` 机器验证目标，强制同时满足 `checkpoint_consistent`（各 rank Checkpoint 一致）与 `step_progression_rate`（Step 推进吞吐恢复），并在模板层拒绝将 `ttft`、`tpot`、`stream_break` 等在线推理延迟指标作为训练恢复判据。

## 增量库存与容量预留

先暂停新动作，排空旧采集者，按版本顺序应用至至少 `0061_inventory_handoff`，同步升级控制面、采集者和 Worker。评估两张库存表 ALTER 的锁等待窗口。0057 的快照保留，旧行没有两个可信水位，禁止回填为当前时间。待新采集者重建并确认代次后再开写。快照包含平台级节点投影与 Pod UID 占用，按平台内部数据授权，限制数据库读取与备份权限。将 `sre` 的 `tenant` 和 `ai_infra.inference` 池限定到受管租户，在已有 `ai_infra` 内配置 `inventory`。

- `mode` 可选 `shadow` 或 `enforce`，省略整个 `inventory` 沿用原路径。把 `cluster_uid` 固定为目标集群 `kube-system` Namespace 的 UID，`shard` 可选 0 至 63，仅用于监控标签。
- 采集实例在 `source` 提供独立的 HTTPS `url`、`ca_file` 和 `token_file` 或 `token_env`。该账号仅需集群级 Nodes 和 Pods 的 list/watch 与 kube-system Namespace 的 get。禁用重定向，禁止与执行账号共享授权。只读取快照的 Worker 省略 `source`。同集群的每个备用采集者均须配置独立可用的读权限。
- 采集实例可设置 `capacity_weight` 为 1 至 10000 的相对处理能力，省略为 1。需要让同一进程分担多个集群时，增加 `additional_sources` 数组，每项含独立的 `cluster_uid` 和 `source`。同一实例的主集群与额外集群不重复，合计最多 64 个。主集群仍是该实例允许动作访问的唯一库存范围。只读取快照的实例省略这两个字段。配置变更需滚动重启，确保每个集群至少有一个其他可用的采集者。
- 先以 `shadow` 运行。每个进程以 1% 概率、最多每分钟一次对比在线容量判断，观察 `inventory shadow comparison` 的 `incomplete`、`different` 和 `more_permissive`。不能将低采样率下的零差异视为验收通过。核查后统一切换 `enforce`。禁止混用会绕过新检查的旧写入端。
- 每个采集进程使用独立实例 ID，约每 5 至 6 秒续约，成员、所有者和候选租约均为 20 秒。PostgreSQL 使用数据库时间。最多 256 个活跃采集进程共用一个成员表，注册事务串行并批量更新租约，不在事务内访问 Kubernetes。按索引对象数和最近更新速率折算 20 秒工作量，按 1024 个对象分档并向上取二次幂。优先分配高负载集群，在具备相应读权限配置的实例间比较分配后的负载与容量比，同分按集群 UID 和实例 ID 决定。增减副本、成员过期或负载跨档均会重新计算分配。
- 同一控制库最多同时冷建 3 个集群，同一集群最多 1 个冷建。候选预热时原持有者继续更新和服务。候选发布必须同时证明 Nodes 和 Pods 进度，任一路时间倒退则继续追赶。快照和所有者代次在同一事务切换。候选失败只释放候选租约，废弃代次不复用。旧持有者无法继续发布、释放或用旧计划派发。异常退出在租约过期或证据过期时阻断写入，此前仍可能读到有效旧快照。重建成功前只允许调查。已经发往集群的请求仍须按效果键核对。
- 每个源默认 5 QPS、突发 10，节点和 Pod 分页加载后用短 WATCH 补齐增量。同一资源版本窗口为 2 秒，版本变化后同时从原游标和一致性读取的水位观察 10 秒。采集客户端超时应覆盖该窗口。不能假定一定收到书签。遇到缺口、权限变化、断流或无法证明进度时撤销对应租约并退避。强制模式的动作不会回退到全量 LIST。推理池扩容和缩容都要求集群身份匹配，执行前再核对已批准的代次和当前水位。缩容不消耗新增设备配额，旧版缺少代次绑定的缩容计划需重新预检和审批。仅在观察到实际 Pod 归属及设备占用后反映绑定，未知状态保留预留。
- 监控主集群 `harness_inventory_incomplete_clusters{shard}` 与 `harness_inventory_watermark_age_seconds{shard,kind}`。快照年龄上限 30 秒，两个水位差上限 15 秒。各采集进程的 `harness_inventory_collector_events_total{event}` 记录 assigned、ready、fenced、source_error 和 rebalance_error。持续阻断时按日志的 cluster_uid 和 epoch 核查集群身份、RBAC、限流、数据库锁等待、时钟和投影大小。回退前暂停派发，处理未决绑定，统一切回 shadow 或移除配置，保留迁移和对账记录。旧二进制可能拒绝未来版本，回退使用兼容新表的构建。

本机可运行 `bash scripts/acceptance-local.sh --inventory`。除 Docker、Kind、kubectl 和 Go 外需要 OpenSSL 及 PostgreSQL 的 initdb、pg_ctl。命令在新建 Kind 集群签发两个短期只读身份，连接仅监听临时 Unix 套接字的 PostgreSQL。验收检查预热期间旧所有者继续可用、提升时旧代次被拒、进程退出后短暂关闭写入并自动恢复。脚本结束时清理本轮集群和数据库。这是单集群双进程故障实验，不能验证 50 个集群的吞吐。

独立验收使用专属 PostgreSQL 测试库和两个只读 Kubernetes 账号。设置 `HARNESS_PG_TEST_URL`、`HARNESS_INVENTORY_TEST_UID`、`HARNESS_KUBE_TEST_URL`、`HARNESS_KUBE_TEST_CA_FILE`、`HARNESS_KUBE_TEST_TOKEN_FILE` 和 `HARNESS_KUBE_TEST_TOKEN_FILE_B` 后运行 `go test -tags=integration -race ./plugins/sre -run '^TestInventoryLiveTakeover$' -count=1 -v`。测试创建和回收隔离 schema，启动两个独立进程，核验水位推进、预热交接与旧代次拒绝，并强制终止第二个进程检查失联阻断和重新接管。测试不写入 Kubernetes 资源。

本地合成回放可执行 `go test ./internal/inventory -run '^$' -bench BenchmarkS01Replay -count=3 -benchtime=1x -benchmem`。Apple M4 上三轮中，50 个集群、每集群 200 个节点与 1 万个 Pod 的冷构建耗时 1.13 至 2.06 秒，更新加编码最慢一轮 P99 为 6.526 毫秒，解码加调度计算最慢一轮 P99 为 7.319 毫秒，GC 后存活堆约 488 MiB。该结果仅涵盖进程内索引，未涵盖 API Server、网络、数据库、多副本冷启动竞争或现场故障切换。生产切换前另做 S01 端到端验证。

## 跨层只读调查

在 `sre` 顶层按需配置以下来源。均需专用只读 HTTPS `url`、可信 CA 和独立凭据。响应体上限 4 MiB，校验 HTTP Date 与本地时钟偏差及证据有效期。配置固定到受信任服务、策略与版本，升级上游时重新验证契约。未配置时不注册对应工具。

- `infershift.services` 以已有推理服务引用为键，值包含 `scope`、`pool`、`ingress`、`traffic_class`、`policy_hash` 和 `calibration_hash`。两个摘要均为 `sha256:` 加 64 位小写十六进制。`inference.capacity_forecast` 根据已有请求号读取 [InferShift 1.0.0-rc.8](https://github.com/rainyZhou2/InferShift/blob/8a3c41634118d8aa59430983378e0533025ff9ad2087fc5f26f4407f615ddadc/contracts/openapi.yaml) 的 Shadow 决策，只输出绑定范围内的增量和瓶颈。
- `threefs_sentinel` 绑定 `cluster`、`config_version`、`policy_hash` 及从训练任务引用到工作负载 ID 的 `jobs`。使用 viewer 账号读取 3FS Sentinel v1 的 overview 与 trends，契约核对版本为 `b5435f6d04ff8e5fddd4b35c033374be1f1bb870c9c425773bde5d46f92699f3`。`training.checkpoint_storage` 仅展示同一完整窗口的检查点延迟及存储共现，无法证明分片完整性或因果关系。

两个工具均为 R0、T3。返回内容不参与动作授权、库存计算或恢复判定。故障时停止使用对应证据，核查只读身份、时间和策略摘要。回退可移除该来源并重启。当前通过协议测试，实际部署连通性和现场效果仍需独立验证。
