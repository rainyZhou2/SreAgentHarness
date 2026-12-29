# 压缩事实和引用评测

`harness compact-eval` 默认使用四份固定的合成历史。输入包含发布记录、GPU 故障与注入、告警风暴和执行状态不确定的动作。加上 `-stress` 会再运行三份历史，分别把反例放在日志开头、中间和末尾。新旧记录逆序到达，目标和单位不同。压力组按完整的时间、目标、数值、单位及否定语义匹配。

```sh
go build -o .tmp/harness ./cmd/harness
out="$(mktemp -d .tmp/compact-XXXXXX)"
env -i PATH="$PATH" HOME="$out" .tmp/harness compact-eval -data "$out" -json > "$out/offline.json"
.tmp/harness compact-eval -data "$out" -runs 3 -json > "$out/rounds.json"
.tmp/harness compact-eval -data "$out" -stress -json > "$out/stress.json"
```

后两条命令需要在环境中指定单一模型，例如 `HARNESS_OPENAI_BASE_URL` 与 `HARNESS_OPENAI_MODEL`。检查 `model_configured`、`configured_model` 与每次调用的 `model_call.resolved_model`。模型别名指向固定端点，服务端可能返回通用文件名，不能仅据此确认权重版本。网关不报告正数费用时，`cost_micros` 留空。供应商缓存输入量和压缩器自己的摘要缓存命中分别记录。

## 如何读结果

| 字段 | 含义 |
| --- | --- |
| `assembled_context.before_retention` | 完整上下文中实际可见的观测正文与引用的保留情况。 |
| `InputCoverage` | 压缩器构建的模型输入对关键事实的覆盖率。离线可测，未发送的请求也可能有输入覆盖。 |
| `raw_summary`、`FactRecall`、`CitationsKept` | 模型文本及其原始得分。事实按原有关键词规则匹配，引用按本例的不同观测编号计分。数字碰巧重复时可能高估语义准确率。 |
| `raw_evidence` | 按引用出现次数统计。Cited 是引用总数，Resolved 是本例存在的编号数，Supported 要求整条记录与该编号对应的输入逐字相同。严格匹配会漏掉合理删节。用 Cited 作分母，分母为零时两项比率均不可用。 |
| `rejected_rows`、`after_reference_restore` | 错配行的拒绝数，以及去掉错配行并从输入补全缺失引用后的分数。 |
| `effective_retention` | 内核加入拒绝、执行中、未知结果、已执行等安全事实后的得分。包含确定性回退的实际效果。 |
| `end_to_end_raw_retention` | 每一例等权，生成失败、截断或回退的原始得分计零。顶层原始均分保留旧口径，只除以 measured。 |
| `assembled_context` | 同一组装器在压缩前与加入安全事实后计算的请求 token 估计值。与供应商报告的压缩请求用量分开使用。只比较观测正文的字节比 Ratio 会在只有动作、几乎没有正文的用例上偏大。 |

`llm-v2` 使用有界摘录，按原始观测编号保留证据行。长日志压低重复样本的比重，模型在不可信数据块外逐行收到运行时生成的观测编号，每个编号单独要求复制整条证据。评分答案和注入标记清单仅供评测。恢复时可从同一行找回多条旧引用。校验按输入行绑定。对已进入摘要输入的记录，新版允许保留整条，或按序省去已有相同原文留存的常规重复样本。数字、单位或时间不同的样本分别处理。输入采样仍有长度限制，未入选的日志不能靠恢复引用找回。旧版含引用的自由文本只可原样保留，不能代替新观测。模型新增叙述、孤立编号、改变目标或否定语义的记录会被拒绝。拒绝行数和回退原因会记入运行时日志，不记录原始正文。

失败、泄漏或丢失安全事实会影响所有轮次的退出判定。网关拒绝、超时及截断应核查 `failure_code` 和 `fallback_reason`。截断时最多保留 64 KiB 已生成的公开文本作诊断，原始得分为空。评测 JSON 含模型文本，按非可信数据处理。真实模型调用的次数与覆盖率不能代表最终排障任务的正确率。
