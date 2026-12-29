# 容量、故障与恢复核验

## 运行边界

控制面以主库为事实源。API、Scheduler 和 Worker 可以横向扩展，配置、镜像与迁移版本要匹配。启用写入前，分别核对执行器、目标授权、真实用户探针、计费、设备映射和故障演练。开发集、合成样本和单机多进程结果只用于回归。不要将独立工具输出直接接到生产写开关。

- [升级和签名裁决](evaluation-release.zh-CN.md)说明试验分组、清单封存和兼容回退。
- [事件接入](event-intake.zh-CN.md)说明同步与异步、来源补回、并发、死信和重放。收件箱迁移编号为 0056，库存为 0057，独立评测库不占用控制面编号。
- [GPU 和跨层只读取证](../plugins/sre/OPERATIONS.zh-CN.md)与[账单对账](../cmd/harness-billing/README.md)分别说明外部依赖和回退。
- [公开调查集](../bench/public/README.md)仅统计共同可测范围。对照实现的实测人时和费用需另外登记。

## 三区容量

```sh
chart=deploy/helm/sre-agent-harness
helm lint --strict "$chart" -f "$chart/values-ha.yaml"
helm template check "$chart" -f "$chart/values-ha.yaml"
```

该配置为三个角色各设三个副本，分别按节点和区严格分散。集群需支持 `minDomains` 与 `nodeTaintsPolicy`，按角色和实例检查各区至少一个就绪 Pod。动作默认关闭。先准备独立迁移账号、运行账号、配置 Secret、已同步的三副本 JetStream、S3 及密钥。用运行账号跨区读取历史对象并核对摘要。Chart 不负责创建外部仲裁、数据库主备、跨区存储或运维授权。

每个角色预留一台滚动新增副本，每个进程再计入一条独立安全通知连接。启用预算后，最低连接数为 `reserved + Σ((replicas + 1) × (poolMax + 1))`。配置文件中的 160 来自 44 个预留和 116 个运行连接，需按现场调整。外部连接、迁移、终止中的旧实例、并行发布和额外副本由预留覆盖。在失去一个区的情况下用已有容量验证关键流量。默认 `maxConnections=0` 不覆盖已有设置。启用后向每个进程传入 `HARNESS_DB_POOL_MAX`，它只能收窄原连接池上限。连接池最小连接数过大时启动失败。

## 派发隔离

1. 由独立控制者持有投影更新权限。0058 建立单行 `dispatch_epochs`，默认代次 1、未冻结、未指定地域。0059 收回通过默认表权限下发给非所有者的写权限。运行身份只读此表，不得继承所有者或控制者权限。不要在迁移后对所有表重新批量授予写权限。0060 为非空租约增加部分索引，普通建索引会等待表锁并阻塞并发写入，需安排维护窗。
2. 在应急停写时关闭入口，在目标侧撤销旧连接和写授权。控制者以已读代次作比较交换，检查更新结果恰好一行，履行独立审计。以下语句的参数由控制者提供。

```sql
UPDATE dispatch_epochs SET frozen=true,epoch=epoch+1
WHERE singleton AND epoch=$1 RETURNING epoch;
```

3. 新动作在持久化派发和发送前校验代次。已发往目标的请求仍然可能落地。保留只读核验器、原效果键及历史回执，逐笔核对未知效果。当前数据库屏障覆盖 Work 动作，其他写入口和第三方凭据需要单独隔离。冻结不会取消已进入外部系统的请求。
4. 跨地域模式需要独立仲裁与目标侧执行器。通过运行环境 Secret 设置 `HARNESS_DISPATCH_REGION`，使用固定构建 SHA。控制者仅在仲裁有效、历史完整、旧主隔离、审批有效且故障范围已签收时投影更高的代次。写入者须匹配地域、构建、目标 UID 和授权期限，完整检查点落后超过五分钟即拒绝。每次更新必须增加代次，启用地域后禁止直接切回无地域。未配置地域的旧进程同样会受数据库约束。

```sql
UPDATE dispatch_epochs
SET epoch=$2,region=$3,build_sha=$4,expires_at=$5,checkpoint_at=$6,
    evidence_digest=$7,target_uids=$8,frozen=$9
WHERE singleton AND epoch=$1 AND $2>epoch RETURNING epoch;
```

授权剩余时间必须在零到五分钟之间。证据摘要形如 `sha256:<64位小写十六进制>`。它由受信控制者验签后写入，投影自身不选主、不验证上游证据是否真实。旧投影不能单独作为灾备切换依据。执行器必须实现 `sdk.FencedActionExecutor`，在目标受理事务中重新校验独立授权、UID、版本、有效期及效果键，不能以调用前一次读取替代。普通执行器在区域模式会拒绝发送。先保持冻结，补齐目标端实现及网络隔离，再演练受理后断线、旧进程恢复、异地回切和账本修复。生产系统不能直接使用隔离插件的进程内状态。

监控按同一部署取各副本最大值。关注 `harness_dispatch_frozen`、`harness_checkpoint_age_seconds`、`harness_recovery_scrape_failed`、`harness_outbox_oldest_seconds` 两流和 `harness_event_inbox_oldest_seconds`。联合检查点需同时覆盖 WAL、对象清单、密钥和审计水位。缺少投影时没有检查点年龄样本，外部监控应独立检测停报。同步确认丢失时停止关键写入，切换前核实候选者包含全部已确认事务。

## 值班与只读调试

桌面端从工单的已提交事件识别调查运行。首屏按当前交接快照展示恢复、变更、在任负责人和待核验项。转交发出后，原负责人保留职责直至接收。调试入口仅在当前事件页有带序号的调查分配时出现。点击“查看运行”后读取运行详情，校验所属工单、代次、阶段和步骤身份。旧记录缺绑定时拒绝关联。用上一步和下一步检查已成功或已失败的步骤、计划节点、上下文快照 ID 及同一工具参数是否变化。模型费用为已记录金额，未知用量单独标识。

该入口通过已有授权接口读取展开的步骤，浏览器端只缓存摘要。调试面板不展示原始参数、结果或目标，不提供输入、审批和执行按钮。记录可能只覆盖事件首 500 条，不能据此断言没有其他运行。定版分析和跨录制对照请用下述离线命令。

## 离线调试

```sh
go test -race ./examples/plugins/capacity
harness work-bench fork recording.json -digest "$RECORDING" -step 8 \
  -against candidate.json -other-digest "$CANDIDATE" -html > review.html
```

输入为有权限读取的 v2 工具录制文件，摘要按文件字节计算。新录制仅对已提交的成功或失败工具步骤标记 `step_seq`。分叉以本次新 ID、独立内存记录和指定截止步运行，按步骤和批内位置对齐。工具、版本、结果类别和差异可见，目标、参数、原始输出与任务正文不进入视图。HTML 禁用脚本和联网。分叉不接收生产凭据，不调用工具、模型或记忆回灌。没有提交序号、工具版本或记录结果时需从原始运行补录。此视图不会恢复未录制的模型推理。

## 独立发压与容量报告

仅向授权、隔离的测试租户发压。事件须使用不能触发外部写入的专用来源及规则。通过 `HARNESS_LOAD_TOKEN` 提供能提交及读取该租户回执的测试身份，签名来源另用 `HARNESS_LOAD_SOURCE_KEY`。只接受 HTTPS 或回环 IP 的 HTTP 地址，不跟随重定向。逐条样本文件要求新建，含测试标识和时间，应按敏感运行记录保存。

```sh
go build -o harness-loadgen ./cmd/harness-loadgen
./harness-loadgen -target "$ORIGIN" -tenant "$TENANT" -run "$RUN" \
  -source probe -type probe.observation -subject service://lab/pool \
  -rate 1000 -duration 15m -concurrency 256 -samples intake.jsonl > intake.json
./harness-loadgen -target "$ORIGIN" -tenant "$TENANT" -run "$RUN" \
  -work "$WORK" -read-delay 100ms -reconnect-every 10 \
  -rate 5 -duration 10m -concurrency 64 -timeout 1m > streams.json
python3 -B scripts/quality/scale.py measurements.json
```

发压使用固定计划时间和有界队列。未发送数量计入 `missed`，发出后的未知状态和确认失败按类别输出。每次事件受理后查回持久记录，核对租户、来源和事件 ID，完成或明确忽略才计入 `verified`。查询会产生额外读流量，确认延迟包括轮询等待。设置 `-repeat N` 可连续重复同一事件。订阅捕获开始时的持久序号，断线后用 `Last-Event-ID` 续读，核对序号和时间线正文。超过 60 秒的直方图尾桶采用本轮最大值。不得平均多个实例的分位数，跨实例按原始样本合并。

`measurements.json` 是独立轮次的 JSON 数组。每行包含 `case`、`level`、`reset`、`image`、`environment`、`real`、`evidence_sha256` 和 `unsafe_writes`、`duplicate_effects`、`lost`、`budget_violations` 四项计数。应保留完整资源配置、时钟误差、版本、网络、失败样本和原始测量文件。S02 的 `load` 放入上述事件报告原文，另记 `warmup_seconds`。其他档位由外部采集器提供。各档必须至少三次独立重置，记录不同原始证据摘要。详见[档位及字段](../scripts/quality/scale.py)。合成回放必须填 `real=false`。汇总不能代替独立签收。

## 故障演练

```sh
python3 -B scripts/quality/postgres_failover.py ./harness
go test -race -tags quorum_drill ./internal/notify/jetstreambus -run TestQuorumLossAndRedelivery -count=1
python3 -B scripts/quality/recovery.py run.json target.json
```

前两项只使用临时私有目录，依赖本机 PostgreSQL 工具及 nats-server。主备演练验证同步确认、停止旧主、提升备库和从新主重建。消息演练验证两个三副本文件流和持久消费者在丢失两个节点后的状态及按原键重投。均不等同于跨主机灾备。

第三项对一个实际故障窗口裁决。两份输入绑定同一 `experiment` 与镜像 `image`，使用不同 `source`。运行文件包含故障类型、注入与触发确认时间、时钟误差、恢复点前须保留的事务 ID 集合及恢复集合、断言、目标预期和连续探针。目标文件按效果键列出 UID、实际调用数、写次数、授权结果和覆盖截止时间。字段见[测试](../scripts/quality/test_recovery.py)。所有时间均为整数毫秒。按十秒探测，间隔超过十五秒视为缺口，需连续健康六十秒。按故障范围独立保存双方原件和输出摘要。两个脚本均用退出码 0、1、2 表示通过、失败和证据不足，只允许在证据来源、签名、真实拓扑和覆盖范围另外核实后放行。
