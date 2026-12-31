# 复核模型的止损提案

[HTTP 盲测](blind-http.zh-CN.md)和[单轮、多轮对照](evaluation.md)共用 `live_choice` 协议。真实模型看到当轮可见的测量值、目标、预定义动作和弃权选项。工作台模拟后续的审批、动作和稳定窗口。该试验可以检查选项选择、校验和模拟验收，无法证明模型自主调用工具、真实部署恢复或根因已确认。

## 输入和动作权限

- `as_of` 是当前轮次的截止时间。只有事件时间和可见时间都在截止时间内的样本及证据进入请求。`metric_goals` 根据可见指标的来源、查询和目标投影工作目标，保留比较运算、阈值、聚合与窗口等条件。不会发送影子验收、目标描述、实验标识、动作效果、审批脚本或预期答案。
- `prior_assessments` 单独列出本模型先前的判断时间、暂定编号和未核实意见。上轮之后才可见的证据带有 `new_since_prior`，包括事件发生更早但本轮才到达的记录。先前意见不能替代观测或触发动作。后续轮次可以改变判断。只有最后一轮的有效选择才可提交提案，执行器继续使用方案中原有的动作名、目标与参数。
- 短且有效的指标记录可以在结构化输入之后再次展示。摘要来自同一批可见记录，放在用户消息中，不能提供新指令。一次请求的用户内容合计最多 48 KiB。摘要含多行、分隔符、无效质量标记或超过预算时仅保留原结构化记录。
- 同一作用域下的多个 `scale_<组件>` 动作，目标与参数完全一致且各组件名是唯一的小写英文字母串时，可在有队列测量的请求中附带组件选项。模型可以直接返回列出的精确组件名或 `abstain`。工作台按本轮列表映射回原方案编号，不根据理由猜测选择。其他情形保留原整数协议，数字字符串无效。
- `queue_measurements` 在先前意见之后列出组件测量。支持以分号分隔的 `<组件> queue <非负整数> (limit <非负整数>)`。同一组件只允许一条记录。已提供上限时给出高于、等于或低于的数值关系，其余条目标为 `limit unknown`。复核时先列上限已知的记录，再列缺少上限的记录，各组按输入顺序展示，原始 `evidence` 保留不变。若没有任何队列严格超过自身已知上限，复核提示会明确当前未证实过载。等于上限或缺失上限都不构成超限。所有选项都交给模型，系统不会按超标程度排序或更改动作。
- 只有缺少 `failure` 且 `choice` 为 0 时才算主动弃权。无观测仍提出动作时拒绝该选择。对上述同目标同参数的扩容选项，末轮提案另用原有指标评估器按截止时间复核该目标的可见指标。还要求被选组件的队列值严格超过其显式上限。缺少上限、记录重复、格式不支持、复核信息超出预算或没有观察到指标超标时拒绝该提案。拒绝记录保留 `rejected_choice` 和 `failure`，不会替模型选择其他动作或改记成主动弃权。此约束也适用于选择原编号的模型，使用自由文本描述队列的旧方案需要先对齐记录格式。
- 提供方失败、格式错误或越界编号单独计为决策失败，仍计入总样本。一次试验不回退到其他模型或离线规则。模型输出的文字不构成验收证据。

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
for size in 0.5 1.5
do
    model="ai/qwen2.5:${size}B-F16"
    for seed in 71 1093791674
    do
        "$out/harness" work-bench blind-http -seed "$seed" -rounds 3 -business \
            -model "$model" -out "$out/blind-$size-$seed.json"
    done
done
for plan in ttft-decision ttft-multi-turn
do
    scenario=bench/cases/008_inference_ttft_queue_saturation.json
    if [ "$plan" = ttft-multi-turn ]
    then
        scenario=bench/scenarios/ttft-multi-turn.json
    fi
    jq '.options |= reverse' "bench/variants/$plan.json" > "$out/$plan-reverse.json"
    for file in "bench/variants/$plan.json" "$out/$plan-reverse.json"
    do
        name=$(basename "$file" .json)
        rc=0
        "$out/harness" work-bench compare "$scenario" -variants bench/variants/live-inference.json \
            -live "$file" -out "$out/report-$name.json" || rc=$?
        echo "$rc" > "$out/report-$name.rc"
    done
done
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

另在隔离副本里交换观测中的组件、改变同一句话中测量值的先后顺序、清空所有可见观测以及保留旧告警标题但令指标恢复正常。分别检查原方案编号、实际动作名、拒绝原因和模型引用的原文。正确选中动作的模型仍可能把超过上限解释成低于上限。使用原题的审批和预期运行反例时，原题的成功条件可能无法满足，需保留失败报告并单独核对模型选择。

## 无证据负载探针

`model-load` 用系统指令说明选项，在用户消息中只传试验身份和空观测。每次运行按并发数 1、5、10 分别请求一次、五次和十次。试验只接受含整数 0 及非空理由的完整 JSON 对象。重复字段、意外字段、工具调用、截断内容和 Markdown 包裹的对象均不通过。

```sh
for size in 0.5 1.5
do
    for round in 1 2 3
    do
        rc=0
        "$out/harness" model-load -model "ai/qwen2.5:${size}B-F16" \
            -model-socket "$HARNESS_BENCH_MODEL_SOCKET" > "$out/load-$size-$round.jsonl" || rc=$?
        echo "$rc" > "$out/load-$size-$round.rc"
    done
done
```

报告保留 `MODEL_REFUSED`，并在 `samples[].decision_failure` 中区分 `unexpected_tool_call`、`incomplete_response`、`invalid_response`、`missing_choice`、`unexpected_choice` 和 `missing_reason`。报告不保存模型回答或提供方错误原文。各档均需校验请求身份、模型、用量、首 token 延迟和完成率。未取得实际账单时费用保持 `null`。本机负载探针不能证明真实工作流的生产并发能力。
