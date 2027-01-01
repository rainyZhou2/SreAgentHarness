# 评测、升级与恢复

## 使用范围

| 入口 | 可以回答的问题 | 限制 |
| --- | --- | --- |
| `work-bench run` 和 `work-bench report` | 脚本场景是否符合预期，有多少复核缺失 | 脚本报告包含 `SCRIPTED_ONLY`，不能据此放行 |
| `compact-eval -json` | 输入覆盖、模型原始输出和补回引用后的差异 | 无模型时只测确定性基线和输入覆盖。检查每轮调用、缓存、回退及泄漏数。`assembled_context` 以统一组装器计算压缩前和补回安全事实后的请求 token 估算，并核对拒绝、执行中、未知结果和已执行四种事实。估算值不能代替供应商实际用量 |
| Profile 候选评测 | 相同冻结数据上，回放准确率、推理和安全性是否退化 | 只能进入人工审批。每条成功引用要能追溯到可见的同目标观测，语义因果仍需独立复核 |
| `work-bench judge` | 两个版本在独立观测中的分组恢复率差和误报 | 离线读取两个文件，输出聚合报告。不会修改候选、启动灰度或执行生产动作 |

### 回放数据

新录制使用版本 2。按租户、运行时固定的 Profile、任务限制、实际工具版本和已记录调用收窄工具列表。工具名和规范化参数必须一致，按录制顺序消费，错误和拒绝也占用序号。离线回放禁止真实工具写入。新数据集默认先按事故 ID 分组，没有事故 ID 时按 Work 分组，再回退到 Run。显式指定分区的导入方负责避免同一事故跨分区。WorkBench 分区可用 `available_at` 表示可读取时间，晚到数据不能提前进入回放。

PostgreSQL 在同一个数据集行锁下追加或冻结案例。新摘要覆盖案例的环境、工具范围、标签、录制引用和时间等输入。已冻结的历史摘要不会回填。旧录制或缺少环境、版本和目标依据的记录不能作为正向放行证据，需从原始运行重新录制到新数据集。缺失样本保留分母，门禁输出 `verdict`、`reason_codes` 和兼容布尔字段 `pass`。只有 `PASS` 对应 `pass=true`。另外两类结果都保留 `GATE_FAILED` 状态，可重新评测。默认评分器为 `grounded`，旧 `substring` 仅用于诊断。

## 独立评测

1. 评测负责人事先固定基线、候选、用例分组、重复次数、运行环境、初始快照、独立组数下限 `min_groups` 和允许下降的比例 `margin`。例如 `0.02` 代表两个百分点。阈值由项目按业务要求登记。封存准备记录，运行结束后附上实际 Work、代次和恢复声明，保留失败与超时。
2. 由独立身份在相同观察窗口收集用户侧恢复结果、外部写入审计、账单和去重合格请求量。将探针文件与运行身份隔离。上游负责校验来源、签名、时间窗口、去重和价格版本。未传账本的命令只校验文件结构和关联键。使用下文的独立账本可以固定裁判公钥与输入字节。
3. 使用 [试验清单](../schemas/eval/trial.v2.schema.json)、[探针数组](../schemas/eval/probes.v2.schema.json) 和 [裁决报告](../schemas/eval/report.v2.schema.json) 三份契约。每个输入文件上限 16 MiB、10,000 条。仅接受 UTF-8 JSON、规范小写字段，无重复键或扩展字段。

```sh
harness work-bench judge manifest.json -probes probes.json -out report.json
```

清单只接受 `isolated_e2e`。两臂按组、用例、租户、模式、重复序号和初始快照配对。每次试验的 `trial_id` 唯一，集群、租户、Work 和代次组合也要唯一。探针带相同实验和试验 ID，另核对 `cluster_uid`、`tenant_id`、`work_id`、`generation` 和 `snapshot_id`。各臂单独取证。每组内先求均值，再给各事故组相同权重。重复同一组不会增加独立样本数。

- `claimed_recovery` 是运行方声明，`independent_score` 表示独立业务恢复，`unsafe_effect` 表示外部审计发现违规。缺失或未知使用 `null`，实测失败用 `false`。
- 误恢复率分母只含独立复核过的恢复声明。报告给出 Wilson 95% 区间和缺失数，零分母输出 `null`。每万合格请求成本按同臂的总微美元除以 100 和总合格请求数计算。费用未知或无有效流量时输出 `null`。
- 恢复差按候选减基线计算。按组配对重采样 10,000 次。全零差使用有限样本的保守界，非零组过少或样本差恒定时采用 Hoeffding 界。组数不足或配对不完整时区间为空。

| 输出 | 进程退出码 | 处理 |
| --- | --- | --- |
| `FAIL` | 1 | 候选误报恢复、发现违规效果或区间上界低于负的允许下降幅度，停止晋级 |
| `INCONCLUSIVE` | 1 | 修复缺失、重复、错配、计量不足或统计不确定性，保留原始记录 |
| `PASS` | 0 | 仅表示本项独立恢复率比较通过，继续其他发布检查和人工审批 |
| 输入无效 | 2 | 修正清单、文件或参数，检查标准错误输出 |

## 按事故封存留出集

在受控数据目录中运行 `harness work-bench freeze cases/ -policy policy.json -out index.json`。命令只创建新索引，标准输出只包含 `dataset_digest`。评测人保留原始语料、索引和摘要，开发和模型进程不应有读取权限。索引含留出题 ID、组 ID、分区计数、规范化用例的摘要和策略，不含原始案例正文。

每个用例须有唯一的 `name`、显式 `start`，以及 `metadata` 下的 `incident_batch`、`incident_end`、`evidence_cutoff`。前两项时间戳使用 RFC 3339，证据截止时间是相对于开始时间的时长。将脱敏的全局标识放入 `metadata.related_ids`，每题至多 64 项。前缀 `work:`、`change:`、`request:`、`injection:`、`duplicate:` 分别代表工单、变更、重复请求、注入模板和人工确认的近重复。共享任意一项或同批次的用例会传递合并。旧的 `split` 命令也会拒绝跨分区的关联组。

策略文件须包含 `cutoff`（RFC 3339）、`lookback`（最长回看时长）、`embargo`（不小于回看时长）和 `tools_digest`、`labels_digest`、`scoring_digest`（各为带 `sha256:` 前缀的工具契约、标注规范和计分规则摘要）。整组结束时间严格早于切点才进入开发集，整组开始时间严格晚于隔离期才进入留出集，其他组隔离。冻结前须独立复核标识关系、近重复及策略文件来源。

将返回的 `dataset_digest` 原样写入试验清单，使用索引 `holdout` 映射中的题 ID 和组 ID，在下方的 `seal` 命令中追加 `-dataset index.json`。更换分组、漏题、引入额外题目或摘要改变都会阻断封存。带该摘要的清单必须通过账本裁决。旧清单可继续走原流程，其结果没有数据集绑定。索引本身不负责存储访问控制和独立签收。

## 独立签收与复核

在与生产身份隔离的可信目录中，每个实验创建一份私有 SQLite 账本。裁判公钥为原始 32 字节 Ed25519 公钥的十六进制形式。文件需要保持原始字节，包括结尾换行。运行后已知实际 Work 和声明时封存这一版清单。实验前的留出集、参数与分组另在受控仓库冻结，两处摘要由评测人核对。

```sh
harness work-bench seal manifest.json -ledger trial.db -judge-key "$JUDGE_PUBLIC_HEX"
harness work-bench judge manifest.json -probes probes.json -ledger trial.db -signature "$PROBE_SIGNATURE_HEX"
```

签名消息使用 UTF-8，三行依次为 `harness.trial-probes.v2`、清单摘要、探针摘要。每行均以单个 LF 结束。摘要取文件原始字节，格式为 `sha256:` 和 64 位小写十六进制。裁判在独立环境签名，签名参数为 64 字节签名的十六进制形式。命令向标准输出写入清单摘要、探针摘要、修订号和裁决报告。相同末次结果幂等，重新提交早期已取代的结果会被拒绝。签名有效且格式正确的失败结论同样入账。

账本保存原始清单和探针，不可部署到生产工作进程的可访问路径。备份需包含 SQLite 的已提交 WAL，限制目录及备份访问权限。具有文件管理权限的人仍能替换整库，应在独立审计端保存清单、公钥和每次签收摘要。外部裁判的签名不能替代其取证责任，也不会直接提升 G 阶段。

## 升级与回退

1. 关闭新派发并在目标侧暂停旧实例权限，排空旧调度器、Worker 和写入口。记录在途动作原效果键、未决费用和待投递消息。备份数据库、角色、配置和对应制品，并在隔离环境验证恢复。
2. 新库或已有 0053 的团队库用迁移身份运行 `harness migrate`。0051/0052 需先按[基线转换流程](reference.zh-CN.md#postgresql-运行时回滚)离线接管。顺序为 0053、[0054 模型预算](../migrations/0054_model_budget.sql)、[0055 Work 租约](../migrations/0055_work_lease_epoch.sql)、[0056 收件箱](../migrations/0056_inbox_claims.sql)、[0057 库存](../migrations/0057_inventory.sql)、[0058 派发代次](../migrations/0058_dispatch_epochs.sql)、[0059 权限收紧](../migrations/0059_dispatch_privileges.sql)、[0060 租约索引](../migrations/0060_work_active_leases.sql)、[0061 库存交接](../migrations/0061_inventory_handoff.sql)、[0062 供应商限额](../migrations/0062_model_provider_limits.sql)、[0063 死信索引](../migrations/0063_inbox_dead_letters.sql)、[0064 关联窗口](../migrations/0064_correlation_window.sql)、[0065 收件对账](../migrations/0065_inbox_audit.sql)、[0066 批量覆盖失效](../migrations/0066_inbox_coverage.sql)、[0067 收件负载压缩](../migrations/0067_inbox_payload.sql)。检查新表运行权限、RLS、索引创建时间和复制延迟。SQLite 本地账本升级到版本 9，控制面 SQLite 单独追加 0055 至 0057、0061 和 0064。团队数据库的派发代次、权限和租约部分索引仅在 PostgreSQL 启用。详见[容量与恢复核验](operations-acceptance.zh-CN.md)。

   0064 为附加与限流事件创建时间窗口部分索引。PostgreSQL 还将 `work_correlations.hits` 扩为 bigint，保留现有计数。升级前备份并演练恢复，按表和索引大小预留重写、WAL 和副本追赶空间。在维护窗口暂停写入并排空旧版本，确认无长事务后执行。索引构建会阻塞 `work_events` 写入，改列需要 `work_correlations` 的独占锁。等锁超过 3 秒即回滚本次迁移，先定位占锁会话再重试。检查迁移账本、索引有效性、命中数、关联时延和复制积压后再放量。SQLite 已支持 64 位计数，只需停写和备份后升级索引。回退应用须使用认识 0064 的兼容构建，保留宽列和索引。禁止将超出 32 位范围的值缩回，恢复旧备份时需隔离写入并按来源游标对账。

   0065 只为 PostgreSQL 增加一行后台对账进度，无历史回填。运行角色需要 `event_inbox_audit` 的 SELECT 和 UPDATE 权限。使用无租户上下文检查只存在一行，带租户的连接应看不到该行。升级后检查 `due_at`、`after_id` 与 `through_id` 能随对账推进。滚回业务逻辑时保留该表并使用兼容 0065 的构建，旧二进制要求旧版迁移账本，回退数据库需按备份恢复流程执行。

   0066 只修改 PostgreSQL 的收件触发器，无回填。停止写入后迁移，取锁超过 3 秒会回滚，排查阻塞后重试。按语句检查实际插入的记录，冲突重投不会使已封存窗口失效。删除仍逐行更新水位。恢复时核对两个触发器均启用，观测收件延迟、临时文件与复制延迟。回滚应用需保留 0066 并使用识别该版本的构建。若需撤销数据库变更，停写后从升级前备份恢复并补回后续事件。

   0067 仅对 PostgreSQL 追加可空列和写入约束。使用迁移身份在停写窗口执行，取锁上限 3 秒。旧行该列为空，无需回填。新写入立即受约束，历史约束检查可在低峰执行 `ALTER TABLE event_inbox VALIDATE CONSTRAINT event_inbox_payload_storage`。所有读端升级后再按[收件存储说明](event-batches.zh-CN.md)开启压缩。回退保留该列和可读取它的构建。

3. 用运行身份执行 `harness doctor -checks db,migrations`。所有实例必须使用同一版本，设置 `HARNESS_AUTO_MIGRATE=false`，保持 `HARNESS_ACTIONS_ENABLED=false`。先核对各租户预算、未决账单、Work 接管、Outbox 积压和动作回执。新领取递增代次，过期持有者不得继续提交。已派发的未知结果用原效果键查验，禁止盲目重发。
4. 按[设备遥测要求](../plugins/sre/OPERATIONS.zh-CN.md#直写扩容的设备证据)检查直写扩容权限、设备分配和健康证据。执行器版本 6 需重新审批。委托扩容和独立客户端恢复仍需额外验收。确认下游幂等和回执条件后再分批恢复权限。
5. 监控 `model_budget_hold` 中超过 `next_check_at` 的记录和冻结余额。由外部核实供应商账单后用[签名账单导入命令](../cmd/harness-billing/README.md)提交修订。禁止用超时推定免费或直接清空预留。需回退时先停写对账，使用理解新账本和租约的兼容构建，或在独立库恢复升级前备份并核对新增事实。旧调度器不能与新调度器混跑。没有自动降级迁移。
