# 可复查的只读故障调查

八道合成题覆盖六次 Kubernetes 调查和两次推理服务调查。固定预案和确定性控制器仅接收离线快照。题面和标注都公开，适合协议与回归检查。数据不支持线上效果、封存盲测、写入恢复能力或第三方产品排名等结论。

## 复算

在仓库根目录执行，需 Go 和 Python 3 标准库。命令保留输入、原始结果和完整报告。

```bash
set -euo pipefail
out=$(mktemp -d)
go build -o "$out/harness-coverage" ./cmd/harness-coverage
"$out/harness-coverage" > "$out/runbook.json"
"$out/harness-coverage" -mode inputs \
  -adapter bench/public/adapter.json -source bench/public/controller.py > "$out/inputs.json"
python3 bench/public/controller.py < "$out/inputs.json" > "$out/observations.json"
"$out/harness-coverage" -adapter bench/public/adapter.json -source bench/public/controller.py \
  -results "$out/observations.json" > "$out/comparison.json"
printf '%s\n' "$out"
```

固定预案在全部题目中通过 7/8，遗漏 `s02` 的传输停滞。Python 控制器仅声明 Kubernetes 支持，交集为 6 题。固定预案在交集中通过 6/6，控制器通过 5/6，遗漏 `k02` 的镜像缺失。`s01`、`s02` 单列在 `excluded_tasks`。两份实现的实际开发工时和运行费用都未知。开发集上的反例与规则一起公开，变更策略时应保留历史结果。

## 协议与边界

- `manifest.json` 固定协议、任务、证据和判定标签的规范化摘要。任务摘要同时绑定判定器摘要。对照前先固定仓库版本和各方适配器声明。文件摘要能校验内容一致性，无法证明运行环境或外部结果的真实性。
- `protocol.json` 固定指令、无模型调用、零令牌、单次只读快照、单题 1 秒和零美元预算。快照按目标 UID、允许的工具、事件时间及证据可用时间共同裁剪。跨目标、迟到、未授权和未来证据不会导出。只将 `inputs.json` 交给被测进程，隔离原始证据与 `labels.json`。
- `adapter.json` 登记名称、版本、支持类别、单文件源码 SHA-256、调参预算与可选实际工时。源码行数按提交的完整文件计算。新增适配器须保持同一证据权限与协议，另存声明和源码。CLI 只读源码并核对摘要，运行被测程序、限制资源并记录实测值由独立运行环境负责。
- 每题返回一条观测，字段见 `controller.py`。保留任务、适配器摘要。诊断需准确提交目标、原因和支持证据 ID 集合。弃权须清空这些字段。超时、拒绝、取消、错误和缺失的结果计入失败。重复提交、非交集任务、未知字段、判定器或输入变化会使结果文件无法复用。无交集时仅允许架构比较。
- `label_passes` 依据独立静态标注统计，`failures` 和 `observations` 支持逐题复核。`elapsed_us` 仅测分类计算。缺少真实费用的题目用 `null`，总成本也为 `null`，该题不计入 `passes_with_verified_budget`。外部计量依据提交方的记录，发布前须另行审计。
- K8sGPT、HolmesGPT、LangGraph、OpenAI Agents SDK 和商业平台均未实测。需要模型、额外工具或不同权限时，应先另行登记共同协议和证据集。
