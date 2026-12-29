# 签名事件批量受理与确认

已有单条接口 `POST /api/events`、`GET /api/events/{id}` 和来源原生 webhook 的响应格式保持不变。批量接口复用[异步收件箱](event-intake.zh-CN.md)和现有表。升级时还需按文末步骤部署积压查询索引。先升级所有接收节点，确保来源策略、密钥、规则和限额一致，再逐个来源启用批量客户端。回退时先恢复单条请求，使用原事件 ID 查询所有未确认项，保留已受理事件并排空收件箱。

## 发送

以有权提交该来源的 Service 身份调用 `POST /api/events?batch=1`，携带 `Prefer: respond-async` 和 `Content-Type: application/json`。服务端须启用 `work.event_inbox.async` 且允许该来源异步受理。签名策略与单条相同，`X-Harness-Signature` 为 `sha256=` 加 HMAC-SHA256 的十六进制摘要。签名覆盖实际传输的完整数组字节，包括分隔符和空白。通过 TLS 发送，凭据由密钥管理系统注入。

数组包含 1 至 64 个 v2 信封，含数组边界的整个请求体上限为 1 MiB。只允许同一个 `source_id`。租户来自认证上下文，任何元素显式传入 `tenant_id` 都会被拒绝。

```json
[
  {"schema_version":2,"event_id":"p-17","source_id":"probe","type":"probe.observation","subject_ref":"service://lab/pool"},
  {"schema_version":2,"event_id":"p-18","source_id":"probe","type":"probe.observation","subject_ref":"service://lab/pool"}
]
```

先校验完整数组、签名和逐项授权，逐项检查原始及规范化后的类型和主题范围，再执行受理。无效输入返回 400，未认证或越权返回 401 或 403，超限返回 413。上述拒绝均不会写入事件。已处理的批次响应带 `Preference-Applied: respond-async` 和按输入顺序排列的 `items`。每项保留 `event_id` 和数值 `status`。全部为重复项时 HTTP 状态为 200，含新项且无错误时为 202，存在逐项错误时为 207。客户端须逐项读取结果，包括 207。

| 单项状态 | 结果和处置 |
| --- | --- |
| 202 | 本次新建并已持久化，返回 `inbox_id`、`received_at` 和当前 `state`。关联由后台执行 |
| 200 | 同租户、同来源和同 ID 的内容一致，返回原回执并带 `duplicate: true` |
| 409 | 相同键的业务摘要冲突，返回 `code: event_conflict`。核对来源记录，禁止覆盖 |
| 429 | 该项超过限额。保留原键和内容，遵守 `Retry-After` 并做有上限的退避 |
| 503 | 提交结果可能未知。使用原键及相同内容查回或重投，禁止换键补发 |

批次可部分成功。事务按唯一新事件计费，重复投递不重复消耗事件和字节额度。超过配额会先回滚整批尝试，再按请求顺序逐项受理。设置来源或租户并发槽、需要卸载正文时直接沿用逐条受理，防止一批占用单个事件的并发额度。整批共用请求截止时间。无响应、整批 503 或收不到完整回执时，保留生产端清单并对账。并行消费者不保证按请求顺序完成，依赖因果关系的事件仍须携带业务代次和顺序信息。

## 确认与处理

Viewer 可调用 `GET /api/events?ids=<inbox_id>,<inbox_id>`，只允许一个 `ids` 参数，包含 1 至 64 个逗号分隔的 36 字符 UUID。成功时 `items` 保留输入顺序和重复项，各项含 `inbox_id`、`state`、`work_id`、`decision` 和仅含 `tenant_id`、`event_id`、`source` 的 `envelope`。无效参数返回 400，缺失或跨租户返回 404，越权返回 403，均不返回部分记录。单条详情仍可使用 `GET /api/events/{id}?decision=1`。

`NEW`、`FAILED` 仍待处理，`DEAD` 需人工处置。只有 `IGNORED`、`PROCESSED` 且具有决策时才可确认，后者还必须包含 Work ID。仅有提交权限的来源可用相同键和内容重投获取回执。

同一批领取的无匹配规则观测，只有租户、来源、主题一致，且无需告警投影、变更、触发、正文加载或过期判断时，才共享一次拓扑读取。存在邻居或活跃事件订阅会转回逐条关联。批量提交在同一事务写入每个事件的决策和终态，逐条核对租约持有者、代次、期限、原状态、内容摘要和规则版本。任一不匹配都会回滚，再按单条保护条件处理。关注 `harness_event_ingested_total` 中的 `batch_fallback`、`conflict`、`overloaded`、`dead`，结合最老队龄、连接等待和数据库执行计划判断是否减载。

## 独立发压器

仅在授权隔离环境使用。通过环境注入 `HARNESS_LOAD_TOKEN` 和 `HARNESS_LOAD_SOURCE_KEY`。确认路径要求同一身份具备 Service 和 Viewer 权限。每个发压进程使用不同的 `-run` 和未占用的采样路径。

```sh
go run ./cmd/harness-loadgen -target "$ORIGIN" -tenant load -run "$RUN_ID" \
  -source probe -type probe.observation -subject service://lab/pool \
  -async -rate 2500 -duration 3s -concurrency 64 -verify-concurrency 32 \
  -batch-size 64 -event-bytes 1024 -timeout 12s -samples "$RUN_ID.jsonl"
```

- `-rate` 按每秒计划投递的事件数计算，`-repeat` 复用相同内容和 ID。默认每个请求一条。仅异步模式支持多条，最多聚合 5 ms 内计划到达的事件，最晚一项到期后才发送。`-event-bytes` 指每个信封编码后的字节数，不含数组分隔符。默认 0 表示不填充。
- `-concurrency` 限制并发发送，独立确认池默认为发送并发与 32 的较小值。`-timeout` 从发送操作开始覆盖提交、排队和最终确认。发送队列满计入 `missed`，确认队列满计入 `verification_overloaded`，均使进程非零退出。不会对拒绝或未知提交自动重投。
- `planned = missed + sent`，`sent = verified + failures`，后者按原因求和。`sent` 统计已启动的操作，`written` 统计 HTTP 传输层报告请求写入完成的事件。`sent_after_window` 和 `written_after_window` 分别记录超出计划窗口的数量。`requests`、`written_requests` 和 `request_status` 按提交请求计数，`status` 按事件计数。确认查询另从服务指标核对。
- `accepted` 含重复回执，唯一持久化数量需按源清单对账。`send_lag_ms`、`write_lag_ms` 从计划时刻计算，`intake_ms`、`confirmation_ms` 从发送操作开始计算。后者包含查询等待，服务端关联时延另用收件箱和决策时间核对。汇总多进程时合并 JSONL 原始时间样本再计算分位数。单条、批量、补回和持续压测分别报告。

- 采样文件的 `sent_ns`、`written_ns`、`admitted_ns` 和 `finished_ns` 记录自本进程起点开始的单调时钟偏移。未写完或未收到回执时省略对应字段。用偏移与 `duration_ns` 比较窗口外数量，避免系统校时改变边界归属。跨进程对时仍需独立校准。
- 默认发送队列容量等于提交并发的请求数。事件模式可显式指定 `-queue-delay`，按给定时段内计划到达的事件数换算排队批次，向上取整。该时段不得超过操作超时，计划事件数上限 65,536。它定义队列容量，不保证等待时长。加大缓冲时单列 `write_lag_ms`、窗口外写完量和从原始计划至确认的延迟，不能用最终补发完成代替窗口内吞吐。

## 积压抓取与升级

PostgreSQL 迁移 [0063](../migrations/0063_inbox_dead_letters.sql) 仅为死信建立部分索引。新查询在同一快照分别统计待处理事件和死信，排除已成功处理的历史记录。计数、最早接收时间及其单位保持不变。SQLite 沿用既有表结构。

团队库先在等量数据副本验证建索引时长及磁盘余量。按[迁移操作单](evaluation-release.zh-CN.md)暂停入口和写入者，在维护窗口用迁移身份执行 `harness migrate`。事务内建立普通索引会扫描历史数据并阻塞并发写入，须限制等待时间、监控复制延迟。无数据回填。确认版本和查询计划，再启动同一版本的服务并恢复流量。回退使用能识别 0063 的兼容构建，保留索引和迁移记录。旧版不接受新账本时须先验证回退构建。

每个副本同时至多执行一次积压抓取，数据库查询共享 1 秒上限。`harness_backlog_scrape_success` 为 0 时该副本本次没有可靠的积压值。检查连接池、锁等待、执行计划、失效元组和采集器是否重叠，勿将缺样当成队列清空。持续缺样应告警。

## 风暴和恢复的复验

在隔离库按实际来源约束预估数据、WAL 和样本文件占用。外部发压进程先落盘计划键和配置，服务端与发压端分别记录版本、时钟偏差和资源限制。为避免影响发送节奏，先编译 `cmd/harness-loadgen`。首段开始后按计划时钟切换下一段，不能等首段确认完才开始恢复段。每段为每个发压进程分配不同的 `-run`，保留非零退出码及原始采样。

| 每段 60 秒 | 发压进程 | 单进程 `-rate` | `-repeat` | 计划投递 | 预期唯一键 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 突发 | 2 | 10000 | 1 | 1200000 | 1200000 |
| 恢复 | 2 | 2500 | 1 | 300000 | 300000 |
| 重投突发 | 2 | 10000 | 2 | 1200000 | 600000 |
| 重投恢复 | 2 | 2500 | 2 | 300000 | 150000 |

复验参数为 `-async -batch-size 64 -event-bytes 1024 -concurrency 64 -verify-concurrency 32 -queue-delay 3s -timeout 12s`。`-repeat 2` 表示每键投递两次。两个进程独立发送，循环结束后等在途请求退出，分别统计 200 重复回执、202 新回执、拒绝、未知提交、确认超时及漏发。对照源键、Inbox ID、决策和副作用记录。重投必须指向相同 Inbox，不能新增决策。按发压器分别计算窗口内写完数，再合并统计。积压清空必须由待处理查询和终态核对共同证明，不能用客户端全部退出或一次指标缺样替代。

### 领取变慢时的定位

按轮次保留 `pg_stat_statements` 的调用次数、平均执行时间和共享块命中数。比较待领取数、每批实际行数、`pg_stat_user_tables.n_dead_tup`、`pg_stat_progress_vacuum` 和检查点时间。在短事务内验证 `idx_event_inbox_due` 的执行计划。活跃写入下，命中索引仍可能扫描大量失效版本。检查长事务、旧快照和清理速度，再调整容量，避免盲目增加领取并发。

本机隔离复验环境为 PostgreSQL 16、两个服务进程、每进程 3 个收件箱 Worker。数据库使用 1 GiB 共享缓存、1 GiB `max_wal_size`、`wal_compression=lz4`、`autovacuum_naptime=2s`、`autovacuum_vacuum_scale_factor=0.05`、`autovacuum_vacuum_cost_delay=0`，保持 `fsync`、`synchronous_commit`、`full_page_writes` 开启。仅用于复验，未修改应用默认值。提高自动清理频率和取消代价延迟会占用更多 I/O，WAL 压缩也需要额外 CPU。共享库先在副本数据上对照测量，并监控前台尾延迟、清理进度和复制延迟。回退时恢复变更前的数据库参数，保留 0063。

### 结果的适用范围

在同一台 Apple Silicon 主机上使用两个本机 HTTP 地址，每轮重建数据库和 JetStream。使用同一租户、来源与主题，观测事件没有匹配规则，无邻接关系和活跃订阅，预期每个新键产生一条 `no_rule` 决策。没有模拟跨区流量，未创建 Work。每轮有两个 60 秒阶段，下表合并每种配置的三轮。P99 按同一轮两个发送进程的事件样本合并计算，展示三轮中的最大值。确认时限从发送操作开始计算。

| `max_wal_size` | 重投占比 | 计划投递 | 唯一决策 | 时限内确认 | 突发受理 P99 | 恢复受理 P99 | 突发窗口外写完 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 GiB | 0% | 4,500,000 | 4,500,000 | 4,467,831 | 785 ms | 1,019 ms | 180 |
| 1 GiB | 50% | 4,500,000 | 2,250,000 | 4,500,000 | 19 ms | 4 ms | 216 |
| 2 GiB | 0% | 4,500,000 | 4,500,000 | 4,500,000 | 387 ms | 252 ms | 216 |

1 GiB 无重投的第二轮出现 29,295 条确认排队过载、2,874 条超时或取消，实际入库和决策均已核对。对照组仅调整临时库的 `max_wal_size` 至 2 GiB，每轮日志中的已完成检查点由 20 次降至 9 次。检查点与宿主 I/O 会影响尾延迟，调大 WAL 上限还会增加磁盘需求和崩溃恢复成本。数值只描述上述测试环境，不能据此认定支持每秒持续处理 2 万条新事件。

三组均未漏发，按原键核对无缺失或多余决策，未产生额外工单、动作或 Outbox。2 GiB 无重投组每轮仍有 72 条在突发窗口外写完，按窗口内完成数折算为 19,998.8 条/秒。正式定容还需测量持续阶梯、独立租户、命中规则的热点关联、实际下游压力和失去故障域后的表现。
