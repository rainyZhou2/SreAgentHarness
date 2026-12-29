# 复核模型的止损提案

[HTTP 盲测](blind-http.zh-CN.md)和[单轮、多轮对照](evaluation.md)共用 `live_choice` 协议。真实模型看到当轮可见的测量值、目标、预定义动作和弃权选项。工作台模拟后续的审批、动作和稳定窗口。该试验可以检查选项选择、校验和模拟验收，无法证明模型自主调用工具、真实部署恢复或根因已确认。

## 输入和动作权限

- `as_of` 是当前轮次的截止时间。只有事件时间和可见时间都在截止时间内的样本及证据进入请求。`metric_goals` 根据可见指标的来源、查询和目标投影工作目标，保留比较运算、阈值、聚合与窗口等条件。不会发送影子验收、目标描述、实验标识、动作效果、审批脚本或预期答案。
- `prior_assessments` 单独列出本模型先前的判断时间、暂定编号和未核实意见。上轮之后才可见的证据带有 `new_since_prior`，包括事件发生更早但本轮才到达的记录。先前意见不能替代观测或触发动作。后续轮次可以改变判断。只有最后一轮的有效选择才可提交提案，执行器继续使用方案中原有的动作名、目标与参数。
- 选择 0 表示明确弃权。提供方失败、格式错误或越界编号单独计为决策失败，仍计入总样本。一次试验不回退到其他模型或离线规则。模型输出的文字不构成验收证据。

## 复测

在仓库根目录使用已安装两款模型的本机 Docker Model Runner。先记录复测种子，冻结代码、方案和模型，再运行对照。每份报告使用新路径。

```sh
umask 077
mkdir -p .tmp
out=$(mktemp -d .tmp/decision-XXXXXXXX)
unset HARNESS_BENCH_MODEL_KEY
export HARNESS_BENCH_MODEL_URL=http://localhost/engines/v1
export HARNESS_BENCH_MODEL_SOCKET="$HOME/Library/Containers/com.docker.docker/Data/inference.sock"
go build -o "$out/harness" ./cmd/harness
for seed in 71 1093791674
do
    "$out/harness" work-bench blind-http -seed "$seed" -rounds 3 -business \
        -model ai/qwen2.5:1.5B-F16 -out "$out/blind-$seed.json"
done
scripts/inference-acceptance.sh --models-local "$out/single.json"
scripts/inference-acceptance.sh --multi-turn-local "$out/multi.json"
```

每个模型只看到首批请求的 HTTP 状态码统计。失败数、总数、百分比和小数比例来自同一批测量。候选版本在选择封存后才采样。独立前测和后测的订单、错误数及响应内容都留在评分端。

| 盲测字段 | 解释 |
|---|---|
| `proposal_per_observed_breach` | 首批请求的错误率达到或超过 1% 时，模型提出有效动作的次数除以可见超标次数 |
| `no_observed_breach_per_impaired` | 独立前测异常但首批请求未超标的次数除以独立前测异常次数 |
| `miss_per_impaired` | 全部异常中未提出动作的比例，包括看不到超标的异常和决策失败 |
| `request_id`、`resolved_model`、`usage`、`ttft_ns` | 网关请求标识、提供方报告的模型标识、用量和首 token 耗时。缺失时不要补作零值或推断实际权重 |

逐轮检查健康对照和隐藏分片的 `input_hash` 是否相同，检查同一可见错误率下不同故障的输入是否一致。即使可见超标均有提案，也要继续看健康误动、独立漏报、错误恢复和有效恢复。种子只改变顺序和部分故障比例，同一组固定场景的重复不能作为独立生产事故。

盲测命令退出 0 表示生成了报告。单轮和多轮对照在预期未满足或回归时可返回非零，应保留报告和退出码。多轮末次结果同时出现在 `inference` 和 `turns` 中，统计调用和用量时只计一次。核对选项顺序变化和证据相反的对照，可以发现小模型只按位置选择的情况。
