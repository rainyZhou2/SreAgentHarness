# 从已提交步骤分叉

默认执行离线回放。每次分叉都生成新的 `sandbox_run`。可选的本机模型只做一次只读诊断，选择下一项需要人工复核的内容。它无法访问生产凭据、工具、执行器、记忆服务或原运行的数据库。分叉不改变原运行，也不证明事故恢复。

## 先在本机核对录制

在已授权的工单调试页导出指定步骤的 v3 录制，将导出时显示的文件摘要与录制分开保存。下例假定本地文件为 `recording.json`，截止步是 3，变量 `RECORDING` 包含 `sha256:` 和 64 位小写十六进制摘要。文件字节必须保持不变，包括换行与编码。

```sh
go build -o ./harness ./cmd/harness
./harness work-bench fork recording.json -digest "$RECORDING" -step 3
./harness work-bench fork recording.json -digest "$RECORDING" -step 3 \
  -against candidate.json -other-digest "$CANDIDATE" -html > review.html
```

只对照同一格式、同一截止步的两份录制。按步骤和批内序号对齐，区分新增、移除、工具契约、入参和响应变化。HTML 不执行脚本，也不连接网络。摘要检测文件是否变化，无法证明文件由谁生成。只使用来自可信导出流程的摘要，并按原工单权限保管录制、差异报告和账本。

- v3 只包含提交状态、序号、工具与版本摘要、参数与响应摘要、结果类别和时间窗标记。支持从 0 开始的显式步号。批内位置从 1 连续编号。非工具截止步须提供已提交状态。比较时给工具及版本分配本次分叉内的别名。结果摘要变化可能来自响应中的元数据，不能直接归因于业务变化。
- 兼容 v2 工具录制，截止步须是带正数 `step_seq` 的已提交工具步骤。离线报告保留工具名称和版本。模型分叉先替换为本次运行的别名。缺失版本、提交序号或必需的结果时拒绝回放，需从原运行重新导出。
- 时间窗 `included` 表示存在先后有效的 RFC 3339 起止时间。`missing` 表示起止不完整或无效。`unknown` 表示没有可识别的时间窗。后两种情况仍能比较已有记录，但无法证明两个观测覆盖同一时段。
- v3 上限 2 MiB、4096 次调用，v2 上限 16 MiB、50000 次调用。无法确认步骤完整性时，先核对原运行的已提交记录。

## 按需启用本机模型

只使用受信任的专用本地服务。Docker Desktop 上先确认模型已安装。下例清空子进程环境，输出到新建的私有目录。模型模式必须显式给出 `-local-model`、一个本地传输地址和一个尚不存在的 `-ledger` 子目录。可以追加上面的对照参数。

```sh
out=$(mktemp -d)
env -i ./harness work-bench fork recording.json -digest "$RECORDING" -step 3 \
  -local-model ai/qwen2.5:1.5B-F16 \
  -model-socket "$HOME/Library/Containers/com.docker.docker/Data/inference.sock" \
  -ledger "$out/fork" > "$out/report.json"
```

套接字模式在 5 秒内只读查询 `/models`，要求唯一匹配本地模型，按已安装模型的 SHA-256 摘要请求推理。模型清单和响应分别保存为 `model_digest` 和 `reported_model`。Docker Model Runner 可能只返回通用标识 `model.gguf`，该响应本身不能独立证明实际加载了哪份权重。

使用已启动的本机 OpenAI 兼容服务时，用 `-endpoint http://127.0.0.1:12434/engines/v1/chat/completions` 替换套接字参数。仅接受 HTTP、字面地址 `127.0.0.1` 或 `[::1]`、显式端口及路径 `/v1/chat/completions` 或 `/engines/v1/chat/completions`。服务必须在首个流式事件返回与请求一致的模型标识。禁止重定向、环境代理、API Key、查询串和远程地址。回环地址只限制本程序的连接目的地，需另行确认本地服务不会向其他服务转发请求。

模型输入只含相对步骤、匿名工具与版本、结果和时间窗类别、差异标记及截止状态。目标、原始身份、文件摘要、任务正文、原始参数和响应都不进入提示。支持 1 至 32 个对齐位置，系统指令与观测 JSON 合计不超过 8192 字节。每个分叉只允许一次请求，限时 60 秒、最多输出 128 token、响应流读取上限 128 KiB。服务器报告的输入含缓存超过 8192 token、输出超限、用量缺失、产生工具调用、非预期模型或返回无效决定均判失败。各分叉独立计量，没有跨进程共享的模型容量保证。

## 核对证据与失败处理

`request.json` 在推理前以 `SENDING` 状态写入，`result.json` 保存同一运行的最终结果。目录和两个文件都只允许新建。模型成功后只保留诊断类别、输入输出摘要、请求与尝试 ID、延迟、用量和差异。分类仅限核对工具契约、时间窗、参数、错误、响应或补充独立证据。自托管费用没有价格依据，`cost_usd_micros` 保持 `null`。用量中缓存输入与未缓存输入分列。

参数错误返回 2，录制、推理或持久化失败返回 1。失败时检查 `inference.failure`、`inference.state` 和账本。若只剩发送前记录、终态不可读或状态为 `UNKNOWN`，需人工核对本机运行器日志和用量。程序不自动重试或切换模型。停用时移除模型参数即可恢复默认离线模式。按原工单保留期清理本地副本。
