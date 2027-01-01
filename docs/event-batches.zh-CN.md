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

后台按领取顺序处理相邻的同租户、同来源、同主题事件，常规租约每段最多 64 条。单条直接处理，不等待凑批。无匹配规则的观测可共享一次拓扑读取。普通信号命中 `create` 或 `attach` 时，还要求事件类型、规则版本和关联键一致。需要告警投影、变更登记、触发、正文加载、过期判断、迟到处理、症状关联或历史回看时逐条处理。拓扑读取失败、发现邻居、租户有活跃事件订阅或缺少模板要求的机器目标时同样走逐条路径。不同消费者之间不保证全局顺序。

同键批次在组锁内核对工单状态和关联窗口。没有可关联的工单时，`create` 只创建一个，`attach` 保留逐事件的 `no_open_work` 决策。每次创建和正常附加都独立写入时间线、唤醒消息和决策中的 `wakes` 引用。超过模板的 `max_event_rate` 后，`attached_throttled` 仍关联工单并累计命中次数，限流窗口内仅保留一次限流标记，不额外唤醒。决策时间在工单与唤醒处理后、提交前记录，包含组锁等待。确认延迟另以客户端读到终态的时间为准。

启用异步收件后，PostgreSQL 对同组、首次处理且命中普通 `create` 规则的批次使用 `FOR UPDATE SKIP LOCKED`。行锁、路由复核和终态写入位于同一短事务，期限 5 秒。后台合并上限由 `work.event_inbox.correlation_batch` 在启动时确定，缺省或 0 表示 64 条，2–256 指定上限，1 禁用此路径。每次合并的持久化信封解码后总计不超过 4 MiB，不等待凑批。若首条无法合并则退回常规租约。请求和回执查询仍最多 64 条。只允许使用本地策略和模板，不进行外部调用。提交时核对租户、原始状态、零代次、无租约、摘要及规则版本，代次在写入终态时递增。崩溃或取消时未提交的事务回滚，其他进程可立即重新领取。跟踪跨度 `event.correlate.work` 的 `event.single_write` 标记此路径。

混合批次、旧租约、失败重试、活跃订阅、外部读取和 SQLite 保留原租约流程。工单、关联计数、时间线、Outbox、逐事件决策与 Inbox 终态在一个事务中提交。持有租约的路径写入终态时逐项复核租约持有者、代次、期限、原状态、内容摘要和规则版本。任一不匹配都会回滚，再按单条保护条件处理，已丢失的租约不能继续写入。监控 `harness_event_correlation_batch_size` 的 `_count` 和 `_sum`，分别表示成功批次数和其中的事件数。`route="work"` 包括未找到开放工单的关联批次，`route="observations"` 表示无规则观测。结合 `harness_event_ingested_total` 中的 `batch_fallback`、`conflict`、`overloaded`、`dead` 和最老队龄、连接等待及数据库执行计划判断是否减载。

## 独立发压器

仅在授权隔离环境使用。通过环境注入 `HARNESS_LOAD_TOKEN` 和 `HARNESS_LOAD_SOURCE_KEY`。确认路径要求同一身份具备 Service 和 Viewer 权限。每个发压进程使用不同的 `-run` 和未占用的采样路径。

```sh
go run ./cmd/harness-loadgen -target "$ORIGIN" -tenant load -run "$RUN_ID" \
  -source probe -type probe.observation -subject service://lab/pool \
  -async -rate 2500 -duration 3s -concurrency 64 -verify-concurrency 32 \
  -batch-size 64 -event-bytes 1024 -timeout 12s -samples "$RUN_ID.jsonl"
```

- `-rate` 按每秒计划投递的事件数计算，`-repeat` 复用相同内容和 ID。默认每个请求一条。仅异步模式支持多条，最多聚合 5 ms 内计划到达的事件，最晚一项到期后才发送。`-event-bytes` 指每个信封编码后的字节数，不含数组分隔符。默认 0 表示不填充。
- `-redeliver-every N` 在每 N 个唯一事件后重复投递最后一个，沿用原 ID、时间、主题和内容。这些投递计入 `-rate`，不能同时设置 `-repeat` 大于 1。例如唯一事件每秒 2,500 条，额外重投 10%，传 `-rate 2750 -redeliver-every 10`。
- `-subject-span N` 给主题追加 `/0`、`/1` 等序号，每 N 个唯一事件递增。默认 0 保持同一主题。`-expect-work` 要求读回 `PROCESSED`、决策与工单 ID，忽略项计入失败。逐事件采样中的 `decision` 和 `work` 可与持久化记录核对。指定 `-gzip-samples -samples "$RUN_ID.jsonl.gz"` 可边写边压缩，采样文件必须为新文件。
- `-concurrency` 限制并发发送，独立确认池默认为发送并发与 32 的较小值。`-timeout` 从发送操作开始覆盖提交、排队和最终确认。发送队列满计入 `missed`，确认队列满计入 `verification_overloaded`，均使进程非零退出。不会对拒绝或未知提交自动重投。
- `planned = missed + sent`，`sent = verified + failures`，后者按原因求和。`sent` 统计已启动的操作，`written` 统计 HTTP 传输层报告请求写入完成的事件。`sent_after_window` 和 `written_after_window` 分别记录超出计划窗口的数量。`requests`、`written_requests` 和 `request_status` 按提交请求计数，`status` 按事件计数。确认查询另从服务指标核对。
- `accepted` 含重复回执，唯一持久化数量需按源清单对账。`send_lag_ms`、`write_lag_ms` 从计划时刻计算，`intake_ms`、`confirmation_ms` 从发送操作开始计算。后者包含查询等待，服务端关联时延另用收件箱和决策时间核对。汇总多进程时合并 JSONL 原始时间样本再计算分位数。单条、批量、补回和持续压测分别报告。

- 采样文件的 `sent_ns`、`written_ns`、`admitted_ns` 和 `finished_ns` 记录自本进程起点开始的单调时钟偏移。未写完或未收到回执时省略对应字段。用偏移与 `duration_ns` 比较窗口外数量，避免系统校时改变边界归属。跨进程对时仍需独立校准。
- 默认发送队列容量等于提交并发的请求数。事件模式可显式指定 `-queue-delay`，按给定时段内计划到达的事件数换算排队批次，向上取整。该时段不得超过操作超时，计划事件数上限 65,536。它定义队列容量，不保证等待时长。加大缓冲时单列 `write_lag_ms`、窗口外写完量和从原始计划至确认的延迟，不能用最终补发完成代替窗口内吞吐。

### 本机隔离的热点工单复验

[运行脚本](../scripts/quality/hot_work.py)在新的私有目录中初始化 PostgreSQL、仅监听回环的 NATS JetStream、两个服务进程和两个发压进程。要求非 root 用户、Python 3.9+、Go、PostgreSQL 16 工具和 `pg_stat_statements`、LZ4、`nats-server`、`gzip`。数据库使用私有 Unix socket，应用以非超级用户连接。令牌和签名密钥按轮生成。工单模板只等待人工确认，禁用动作执行，不配置模型。结束后关闭本轮服务并清理临时实例。输出目录必须尚不存在。

```sh
trial=$(mktemp -d)
go build -o "$trial/harness" ./cmd/harness
go build -o "$trial/harness-loadgen" ./cmd/harness-loadgen
python3 scripts/quality/hot_work.py run --bin-dir "$trial" --out "$trial/hot" \
  --scenario hot --rate 5000 --seconds 3 --redeliver-every 10
python3 scripts/quality/hot_work.py run --bin-dir "$trial" --out "$trial/mixed" \
  --scenario mixed --rate 5000 --seconds 3 --redeliver-every 10
python3 scripts/quality/hot_work.py audit --out "$trial/mixed"
```

脚本的 `--rate` 表示两个发压进程合计的每秒**唯一事件数**，须能平均分配且各自的重投次数为整数。`--redeliver-every 10` 为额外 10%，`2` 为额外 50%，默认无重投。每个信封 1 KiB，签名异步批次最多 64 条。`hot` 全部落在同一主题。`mixed` 一半落在该主题，另一半每 125 个唯一事件轮换主题，两路都匹配 `hot-signal` 创建规则。工单每分钟最多附加 120 条，超限仍逐条留存决策。根据资源余量增加 `--seconds`，每轮使用新的 `--out`。

`--workers` 指**每个服务副本**的收件箱 Worker 数量，可取 1 到 32，默认 3。异步批量关联在单次处理量不足半批时，轮询间隔按每个 Worker 5 ms 计算，上限 25 ms。达到半批后恢复 5 ms，满批连续处理，失败仍等 1 秒。对照试验只改这一项，另建输出目录，检查 `profile.psv` 中关联组行锁和领取查询的调用次数、耗时与共享块命中数。减少并发可能降低同键争用，也可能影响独立工单的吞吐。

默认按单条事件均匀到达。源端按整批上报时，可显式指定每个进程的 `--batch-rate`（发压器 `-batch-rate`）。每秒至少 200 批，必须整除每个进程含重投的投递速率，每批 2 到 64 条，持续时间必须覆盖整数批。首批从零时刻到达，每条的计划时刻为所属批次的时刻。实际发送和请求体写完仍取原始时钟。两种到达模式分列，不能互相替代。

例如 `--rate 20000 --seconds 60 --redeliver-every 10 --batch-rate 200 --require-burst-window` 会让两个进程各每 5 ms 发一批 55 条。运行和复核都支持 `--require-burst-window`。要求全部 120 万唯一事件及重投在窗口内写完、逐条对账成功、300 秒内决策并排空。无恢复段时只覆盖突发窗口和停流排空。单看 `ok` 只能说明对账通过。

连续恢复测试可用 `--rate 20000 --seconds 60 --redeliver-every 10 --batch-rate 250 --recovery-seconds 60 --require-burst-window`。每个进程在同一时钟上每 4 ms 发一批，首分钟每批 44 条，下一分钟每批 11 条。发压器的 `-recovery-rate` 含重投。两段共 150 万个唯一事件，保持同一工单、连接池、数据库和确认队列。首次窗口按 60 秒截断，后一段按自身截止时间检查。总投递数包括恢复段，`unique_written_per_second` 仅统计突发段。`drain.json` 从突发结束计时，包含恢复段耗时。按 10 秒分桶复核积压与延迟。

`--compress-payloads` 打开两个副本的正文压缩。查看 `storage.json` 中按 ID 取前一万条的压缩命中和字节数、全表含索引大小、WAL 及清理统计。填充内容可高度压缩，上线前需用实际载荷复验。

临时库保留持久性设置，使用 1 GiB 共享缓存、默认 2 GiB WAL 软上限（`--wal-gib` 可设为 1–32，启动时核对数据库实际值）、LZ4 压缩和下文的自动清理参数。脚本启动前按事件数预估空间，运行中监测磁盘、交换空间和服务及发压进程的内存。可用空间低于 8 GiB 时中止。单机压力测试会使用本机 CPU 和 I/O，请在专用环境运行。

`--vacuum-delay-ms` 控制隔离库的自动清理成本延时，范围为 0–100 毫秒，默认 0。校准和长测使用相同的值。检查 `conditions.json` 中的实际参数、`postgres.log` 中耗时至少 250 毫秒的自动清理、检查点和 `profile.psv` 末尾四个字段（最长执行毫秒、读块、脏块、WAL 字节）。提高延时可降低瞬时 I/O，也可能导致死元组堆积。先用等量数据检查磁盘增长和最差窗口。

可传 `--pilot <已核验目录>` 校准空间预算。要求至少 5 万个唯一键通过核验，二进制、服务配置、WAL 上限、场景和重投参数相同。按该轮数据库增长和证据大小估算每键占用，增加 35% 余量并按每键至少 4 KiB 计算，另预留指定的 WAL 上限加 1 GiB 临时空间。查看 `disk.json` 中的预算和参考轮摘要。预算无法保证高峰用量，校准后仍执行运行期保护。

检查 `plan.json` 中的源键与主题清单摘要、`conditions.json` 中的二进制摘要和环境、`result.json` 中的逐键核验结果。两份压缩 JSONL 保留每次投递，`events.tsv.gz` 和 `export.sql` 记录独立数据库核验。脚本核对回执、规则版本、决策、候选工单、关联命中次数、时间线和唤醒引用，分别统计决策引用与包含调度通知的全部 Outbox，并要求动作、工具效果和 Run 均为零。

`controls.sql` 按工单时间线的 `occurred_at` 计算滚动 60 秒内的最大附加数与限流标记数，分别要求不超过 120 和 1。跨分钟的场景允许后续窗口继续附加。核对查询超时为 30 秒。文件摘要供 `audit` 离线复核。核验不完整、漏发、确认失败、指标缺样或不一致时进程非零退出。

`run` 和 `audit` 均支持 `--require-sustained-window`。该选项额外要求 1000、2500 或 5000 个唯一事件每秒且持续至少 900 秒，全部唯一键在窗口内写完，完整对账，受理 P95 ≤ 100 ms、P99 ≤ 250 ms，关联 P99 ≤ 5000 ms。检查 `sustained_window.checks` 逐项定位。受理从发送开始，`planned_to_intake_ms` 另含调度与排队。单窗口通过仍需核对完整预热、阶梯、60 分钟长稳和独立重复轮次。

`windows` 按各进程计划时刻每 10 秒分组，`db_ms` 从收件箱接收时间算到决策记录时间。检查 `unique.written_in_window` 和 `counts.written_after_window` 以区分计划窗口吞吐与最终完成量。`ok` 仅表示本轮回执、对账与指标检查通过。需单独检查持续时间、P95、P99、窗口外写完数及跨进程时钟误差。该环境仅覆盖单机、单租户、同来源的普通信号创建规则，不能替代完整阶梯、跨租户、多故障域或有序告警验收。

## PostgreSQL 收件存储

在迁移 [0067](../migrations/0067_inbox_payload.sql) 和所有 API、后台服务、审计读端升级完成后，可将 `work.event_inbox.compress_payloads` 设为 `true`。默认关闭。新写入且带原文摘要的内联 JSON 正文至少 512 字节、Snappy 编码节省至少四分之一时，将正文存入 `payload_snappy`，元数据和摘要仍保留。SQLite、已卸载和不适合压缩的正文沿用原路径。按未压缩大小计费，去重使用原事件摘要。读取时先校验声明长度，再验证 JSON 和原文摘要。验证失败返回错误。清理正文会同时清除压缩值，限量回收跳过被锁的收件与关联记录。

配置变更随服务重启生效。关闭压缩只影响后续写入。备份和恢复要包含新增列，直接读取数据库的工具需识别 Snappy 块。保留兼容 0067 的回退构建，存在压缩值时禁止切回只能读 JSONB 的旧版本。上线前用实际正文分布核对压缩收益、CPU、WAL、持久受理尾延迟、待处理数和校验错误。短期可在只读副本按时间范围抽样核对 `octet_length(payload_snappy)`。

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

回执查询按下一次到期时间排队，等待重查的记录继续占用队列容量，查询线程可处理后续回执。每个请求的期限仍从首次发送时计算。达到容量上限会记录 `verification_overloaded`，超时仍计入失败。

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
