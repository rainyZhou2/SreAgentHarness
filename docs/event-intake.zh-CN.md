# 事件异步受理与故障恢复

先部署 PostgreSQL 迁移 `0056_inbox_claims`。SQLite 在打开时按本地迁移账本升级。新列采用空值或零默认值，原记录无需全量重写。索引创建和列变更可能等待表锁，请在维护窗验证实际数据量、复制延迟和锁等待。**启用前排空并停止旧版 Inbox 扫描器和写入进程**。旧进程不校验租约，禁止和新版同时处理事件。所有写入节点须使用相同的来源、关联规则和限额配置。

以下参数用于隔离环境试运行，容量需按真实负载校准。

```yaml
work:
  event_inbox:
    async: true
    async_sources: [alertmanager]
    workers: 2
    offload_bytes: 65536
    tenant:
      max_pending: 4000
      max_concurrent: 16
      per_second: 500
      bytes_per_second: 8388608
  event_sources:
    alertmanager:
      tenants: [operations]
      require_signed: true
      secret_env: ALERTMANAGER_HMAC_KEY
      intake:
        max_pending: 2000
        max_concurrent: 8
        per_second: 250
        bytes_per_second: 4194304
```

- 配置在进程启动时生效。默认同步，开启后仅对带 `Prefer: respond-async` 的请求异步受理。`async_sources` 为空时对全部授权来源开放，最多可指定 16 个来源。来源历史补回也按此名单选择处理方式。每进程默认 1 个工作协程，最多 32 个，常规租约单次领取最多 64 条。PostgreSQL 首次关联可按 `correlation_batch` 合并更多同组小事件，满批立即续取，空闲时 5 ms 后重查。
- 限额为 0 表示不设该项限制。租户预算跨来源，来源预算按租户和来源分别计算。PostgreSQL 用事务级并发槽、秒级计数和待处理索引在各副本间协调，SQLite 单写者串行执行。字节数按持久化信封加卸载正文计。待处理上限按 NEW 和 FAILED 合计，检查代价随该范围内的积压增长。大批量压测需记录数据库锁等待。
- `offload_bytes` 默认为 0。设置后超过阈值的内联正文会先存到配置的制品库并读回核对。多副本需共享同一制品库。源端已经提供的引用不会自动取回。制品的清理与访问控制需独立配置。尚未提交的受理可能遗留无引用制品。
- [签名事件批量接口与发压器](event-batches.zh-CN.md)使用 `POST /api/events?batch=1` 和 `GET /api/events?ids=…`，与来源原生 webhook 分别解析。
- `POST /api/events` 和 `POST /api/sources/{source}/events` 沿用原鉴权、签名与大小约束。异步成功响应带 `Preference-Applied: respond-async`。单条回执带 `inbox_id`、`received_at`、`state`、`location`，来源原生 webhook 逐项检查 `events` 和 `failed`。202 仅承诺数据库已提交。Viewer 可读 `GET /api/events/{id}?decision=1`。仅有 Service 权限的来源可按原键和相同正文重投查询。
- 重投键由租户、来源和外部 ID 组成。摘要 v1 保留规范化业务内容，忽略追踪 ID、接收时刻、观察时刻及推断的发生时刻。旧记录首次重投时按同一算法验证并补摘要。已清除正文且无摘要的旧记录保守返回冲突。单条重复记录返回 200 和原回执。即便同步请求遇到提交确认丢失，重试也只返回已受理的记录，NEW 状态由后台任务接管。409 要核对源清单，429 要按 Retry-After 退避，503 或断连后只能按原键和原内容查询或重投。保留期结束后键也会释放，记录保留期必须覆盖重试和补回窗口。
- 除[同事务首次关联](event-batches.zh-CN.md)外，关联按 30 秒租约和递增代次领取。告警投影按 Inbox ID 独立去重，工单、观察触发、唤醒消息、关联决策与终态同事务提交。失败指数退避，默认第 5 次失败进入 DEAD。规则版本漂移会停止本次关联。修复依赖或核准新规则后，启用异步功能的租户管理员可调用 `POST /api/events/{id}/replay`，仅重排未清除正文的 DEAD 事件，沿用原 ID 并重新绑定当前规则。历史补回页可携带与 `events` 顺序一致的 `event_ids` 独立清单，缺失、重复或同键冲突时检查点不推进，来源需沿原游标补齐。没有清单时完整性仍依赖来源端的游标和封窗声明。
- 监控 `harness_event_inbox_backlog`、`harness_event_inbox_oldest_seconds` 和 `harness_event_ingested_total`。关注 `decision` 为 `conflict`、`overloaded`、`dead`、`audit_failed`、`audit_mismatch` 的增量。异步任务按主键循环分页检查终态与决策、工单、已记录的 Outbox ID，旧决策缺少唤醒 ID 时无法回溯该项。对账按页读取，持续写入时不代表全局一致快照。缺口需人工核对，禁止直接重放已经生效的写入。
- PostgreSQL 各副本共用 `event_inbox_audit` 的一行进度。每轮固定当时可见的最大 ID，每页最多 500 条，事务限时 3 秒。行锁仅覆盖当前页和进度提交，失败后其他副本可从原位置接管。按数据库时间控制页间隔至少 50 毫秒，轮间隔至少 1 分钟。后到、迟提交或处理状态改变的记录由后续轮次复核。SQLite 使用进程本地游标。若 `audit_failed` 持续增长，先检查运行权限、对账行、数据库等待和查询超时。
- 回退先停止上游异步请求，排空待处理项并确认活跃租约已释放，然后关闭 `async`。保留新版数据库和同步处理进程。回退至不识别新迁移的旧二进制需另行准备兼容版本或验证过的完整备份，不能直接删除列或手改迁移账本。
