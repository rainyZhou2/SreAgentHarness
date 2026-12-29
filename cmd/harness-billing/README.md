# 供应商费用对账

这是供受信任的计费操作员或离线任务使用的一次性命令。仅接受经核对且已签名的美元实收费用。它不访问模型供应商，不补发请求，也不通过过期时间释放未知预留。

## 部署

1. 先用现有迁移流程部署 `0054_model_budget` 及后续兼容版本。命令检查迁移校验和，不自动迁移。给 `HARNESS_DATABASE_URL` 配置启用 RLS 的非超级用户、无 BYPASSRLS 权限的 PostgreSQL 写库账号，使用受保护的 Unix socket 或 `sslmode=verify-full`。允许读取迁移账本、查询和更新三个预算表及 `model_request_attempts`、查询和追加 `model_usage_ledger`。
2. 在独立可信计费系统中核实供应商原始账单和物理尝试的映射。每次导入限定一个租户和一个供应商。由部署方将该组合的受信任 Ed25519 公钥以 PKIX PEM 格式只读挂载到 `HARNESS_BILLING_PUBLIC_KEY` 指向的文件。禁止从账单上传位置选择公钥，私钥留在签名系统，任务参数及环境只能由可信运维配置。
3. 运行 `go build -o harness-billing ./cmd/harness-billing`。签名覆盖原始 CSV 的全部字节，文件换行和编码也属于签名内容。签名文件是 64 字节的 Ed25519 二进制分离签名。

```sh
./harness-billing -tenant "$TENANT_ID" -provider "$PROVIDER_ID" \
    -file "$SIGNED_CSV" -signature "$SIGNATURE_FILE"
```

## CSV v1

首行固定为

```csv
format,tenant_id,provider_id,attempt_id,request_digest,provider_request_id,price_rev,revision,currency,status,actual_micros
```

- 每行填入 `harness-billing-v1`、受权租户、供应商、物理尝试 UUID、原始预留的 64 位小写十六进制 `request_digest`、经供应商确认的非空请求号和该次预留的 `price_rev`。如系统已记录请求号，签名值必须一致。若中断前没有记录请求号，签名方必须先通过独立凭证确认映射。无法确认时保持原预留并转人工。
- `revision` 为当前有效 `usage_revision + 1`，相同有效回执的原样重放使用相同修订号。币种固定为 `USD`，状态为 `CONFIRMED`，金额为该次尝试的实付总额，以十进制正整数微美元计。负值、零、未知、行内缺项、跨行重复请求号和重复尝试都会阻止本批导入。
- 单文件最多 1 MiB、500 条。校验签名后批量核对所有行。每行沿用网关预算事务，锁定原 UTC 日桶、Run 和预留，写入费用差额及修订链。已报告的 token 数继续保留，缺失用量不推算。首笔签名对账用租户、供应商和请求号派生唯一用量 ID，拦截跨文件把同一回执用于不同物理尝试。后续更正必须使用新的修订号。
- 进程输出账单和公钥的 SHA-256 指纹，`acknowledged` 包含已经入账的幂等重放。保留原始签名材料和命令日志供审计。单次查询限 5 秒，逐笔事务各限 10 秒，对账总时限 2 分钟。逐笔提交，若异常退出，先核对当前修订号和余额。没有后续修订时可重放原文件，若有后续修订则需核对剩余记录并重新签发。超出预留的实付按原规则入账并冻结有上限的预算桶，需人工复核。
- 上线前先与实际供应商账单核对绑定和价格版本。回退时停用导入任务并保留账本，纠错通过可核验的新修订处理。超过 15 分钟仍未知的记录应交给值班人员核查。此命令不负责拉取原始账单或自动处置超时。
