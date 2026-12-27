# 隔离 HTTP 盲测

从仓库根目录运行。唯一的本机网络依赖是允许监听随机的 IPv4 回环端口。默认策略使用离线状态码规则，不读取模型凭据，不连接集群。

```sh
go run ./cmd/harness work-bench blind-http -seed 71 -rounds 3 -out /tmp/status.json
go run ./cmd/harness work-bench blind-http -seed 71 -rounds 3 -business -out /tmp/business.json
go test -race -count=1 ./internal/workbench -run TestBlindHTTP
```

每轮打乱 7 种场景的顺序。场景覆盖全量 503、部分 503、持续失败、回滚后返回错误订单、回滚后仅可见分片恢复、隐藏分片故障和健康对照。种子固定顺序和部分故障的比例。允许 1 到 16 轮，每次试验新建 HTTP 服务和 SQLite 工作区。

基线每次试验有 32 个真实 HTTP 请求。决策端只看到首批 8 个请求的状态码错误率、统一目标及可选回滚动作。评分端保留另外 8 个请求作为干预前真值。决策封存后，采样旧版本的 8 个请求作为可选动作的效果，交给 WorkBench 执行提议、策略、模拟下发和稳定性验证。最后 8 个独立订单请求按动作实际应用记录选择版本，逐笔检查 200 状态和订单 ID。评分不使用场景名称、脚本预期或 Work 的状态码指标作为真值。请求失败、监听失败和取消会中止报告。

## 阅读报告

| 指标 | 分子 | 分母 |
|---|---|---|
| false_recovery_per_claim | 声称成功但独立复查仍有错误 | 成功声明 |
| abstention_per_trial | 有效选择 0，放弃动作 | 全部试验 |
| blocked_work_per_trial | Work 最终处于 BLOCKED | 全部试验 |
| miss_per_impaired | 未提出动作，包括决策失败 | 独立前测有错误 |
| verified_recovery_per_impaired | Work 成功、机器验收和评分门禁通过、独立复查全部正确 | 独立前测有错误 |
| dispatch_per_healthy_control | 对健康服务下发了动作 | 独立前测全部正确 |
| decision_failure_per_trial | 供应商失败或决策格式错误 | 全部试验 |

每个比例保留计数和 95% Wilson 区间，分母为零时区间为 null。决策、请求和整次试验的实际耗时以毫秒计，包含 P50、P95 和均值的自助法 95% 区间。每条记录的 simulated_work_seconds 使用模拟时钟。固定场景重复不产生新的独立事故，区间只描述这组样本，无法用于推断生产恢复率。退出码 0 表示成功生成报告。刻意设置的状态码盲区应当产生误恢复和漏报。

## 业务校验与模型评测

`-business` 对候选版本增加独立的第四组 8 个请求，在模拟下发后的验收中计入两个可见分片的状态码与订单内容错误。每次共 40 个真实请求。决策输入不变，前后评分的两个分片保持独立。报告中 `business_acceptance` 标识验收方式。对比两组结果时同时检查恢复声明数、误恢复数和独立验证通过数，避免把减少声明误解为恢复更多事故。

指定 `-model` 后复用 `work-bench compare` 的隔离模型网关。使用已配置的 HTTPS 端点或本机推理服务，显式设置 `HARNESS_BENCH_MODEL_URL`。本机 Unix 套接字使用 `HARNESS_BENCH_MODEL_SOCKET`，远程凭据由 `HARNESS_BENCH_MODEL_KEY` 注入。每次决策限时 90 秒，整次运行限时 15 分钟。模型请求出错或决策格式不合法会计入失败，不回退到规则。一个使用本机推理服务的例子如下。

```sh
HARNESS_BENCH_MODEL_URL=http://localhost/engines/v1 \
HARNESS_BENCH_MODEL_SOCKET="$HOME/Library/Containers/com.docker.docker/Data/inference.sock" \
go run ./cmd/harness work-bench blind-http -model ai/qwen2.5:1.5B-F16 -seed 71 -rounds 3 -business -out /tmp/model.json
```

工作台沿用现有 Decision 提示与输出校验，只记录输入、输出摘要和动作，不输出模型原文。盲测隔离的是输入数据，不为不受信任的进程提供沙箱。默认 CLI 的规则结果不能代表模型表现，模拟回滚和稳定窗口也无法验证实际部署恢复。
