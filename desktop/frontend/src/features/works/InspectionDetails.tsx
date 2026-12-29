import { useState } from "react";

import { getAppBridge } from "../../bridge/bridge";
import type { Inspection, InspectionStep } from "../../bridge/inspection";
import { useI18n } from "../../i18n/I18nProvider";

type Manifest = NonNullable<InspectionStep["models"][number]["context"]>;
type Follow = (ref: string) => void;
const retentionLabels = {
  full: ["Full", "完整保留"],
  protected: ["Protected", "受保护"],
  observation_limit: ["Observation limit", "单次观测上限"],
  request_limit: ["Request limit", "请求预算"],
  history_limit: ["History limit", "历史预算"],
};

function ContextReview({ context: c, follow }: { context: Manifest; follow: Follow }) {
  const zh = useI18n().locale === "zh";
  const sections = zh ? ["指令与技能", "工具定义", "目标与历史", "动态证据与指令"]
    : ["Instructions & skills", "Tool schemas", "Goal & history", "Evidence & instructions"];
  const groups = [
    [zh ? "证据" : "Evidence", c.evidence], [zh ? "记忆" : "Memory", c.memory],
    [zh ? "移除记忆" : "Removed memories", c.removed_memory], [zh ? "技能" : "Skills", c.skills],
  ] as const;
  return <>
    <p>{zh ? "输入估算" : "Estimated input"} · {c.initial && c.initial !== c.estimate ? `${c.initial} → ` : ""}{c.estimate} tokens
      {c.window && <> · {zh ? "窗口" : "Window"} {c.window}</>}
      {c.max_output && <> · {zh ? "输出上限" : "Output limit"} {c.max_output}</>}
      {c.template && <> · {c.template}</>}
    </p>
    <dl>{["A", "B", "C", "D"].map((code, i) => (
      <div key={code}><dt>{code} · {sections[i]}</dt><dd>{c.section_tokens[code as keyof Manifest["section_tokens"]] ?? "—"}</dd></div>
    ))}</dl>
    <p>{zh ? "压缩代次" : "Compaction epoch"} {c.epoch}
      {c.compacted_before !== undefined && <> · {zh ? "摘要边界（不含）" : "Summarized before"} #{c.compacted_before}</>}
      {c.digest_removed && <> · {zh ? "已移除历史对话摘要" : "Conversation digest removed"}</>}
      {c.reductions?.length && <> · {zh ? "裁剪策略" : "Reduction passes"} · {c.reductions.join(" · ")}</>}
    </p>
    {c.retention?.length ? <ul>
      {c.retention.map((item, i) => <li key={i}>
        <button type="button" className="btn btn-sm" onClick={() => follow(item.ref)}>{item.ref}</button>{" "}
        {retentionLabels[item.reason][zh ? 1 : 0]} · {item.kept} / {item.original} B
        {item.offloaded && <> · {zh ? "卸载" : "Offloaded"} {item.offloaded} B</>}
      </li>)}
    </ul> : c.truncated_steps?.length ? <p>{zh ? "裁剪步骤" : "Truncated steps"} · {c.truncated_steps.join(", ")}</p> :
      <p className="note">{zh ? "没有逐条观测保留记录。" : "No per-observation retention records."}</p>}
    {groups.map(([name, items]) => items?.length ? (
      <details key={name}><summary>{name} · {items.length}</summary><ul>
        {items.map((id, i) => <li key={i}><code>{id}</code></li>)}
      </ul></details>
    ) : null)}
  </>;
}

export function InspectionDetails({ step, follow }: { step: InspectionStep; follow: Follow }) {
  const { locale, t } = useI18n();
  const zh = locale === "zh";
  return <>
    {step.gaps?.map((gap) => <p key={gap} className="note note--warning">{gap}</p>)}
    {step.calls.map((call) => <div key={call.ref}>
      <b>{call.ref} · {call.name} @ {call.version ?? t("common.unknown")}</b> · {call.outcome}
      {" · "}{zh ? "时间窗" : "Window"} {call.window}
      {call.offloaded && <> · {zh ? "已卸载" : "Offloaded"} {call.offloaded} B</>}
      {call.verification && <> · {call.verification} #{call.verifies}</>}
      {call.previous && <p>
        <button type="button" className="btn btn-sm" onClick={() => follow(call.previous!)}>{call.previous}</button>{" → "}
        <strong>{call.changes.length ? (zh ? "参数有变化" : "Arguments changed") : (zh ? "参数相同" : "Arguments unchanged")}</strong>
      </p>}
      {call.changes.length > 0 && <ul>{call.changes.map((item) => (
        <li key={item.path}><code>{item.path}</code> · {item.kind}</li>
      ))}</ul>}
    </div>)}
    {step.models.map((route, index) => (
      <section key={index} className="inspection-route">
        <b>{zh ? "模型路由" : "Model route"} · {route.alias} · {route.status}</b>
        {route.selected && <> · {zh ? "已提交决定采用" : "Selected by committed decision"}</>}
        <ol>{route.attempts.map((a, i) => (
          <li key={i}>
            {a.endpoint} → {a.model} · {a.status} · {a.usage}
            {" · "}{a.input_tokens ?? "—"} ↑ {a.output_tokens ?? "—"} ↓
            {" · "}{a.cost_micros === undefined ? t("common.unknown") :
              `${a.cost_micros} µUSD${a.usage === "UNKNOWN" ? (zh ? "（待核）" : " (pending)") : ""}`}
          </li>
        ))}</ol>
        {route.gap && <p className="note note--warning">{zh ? "上下文不可核实" : "Context unavailable"} · {route.gap}</p>}
        {route.context && <ContextReview context={route.context} follow={follow} />}
      </section>
    ))}
    {step.approvals.map((a) => <p key={a.id}>{zh ? "审批" : "Approval"} · {a.id} · {a.risk} · {a.status}
      {" · "}{zh ? "所需人数" : "Required"} {a.required} · <time>{a.decided_at ?? a.created_at}</time>
    </p>)}
    {step.receipts.map((r) => <p key={r.event_seq}>{zh ? "已提交事件" : "Committed event"} #{r.event_seq}
      {" · "}{r.event} · <time>{r.at}</time>
    </p>)}
  </>;
}

export function ForkExport({ data, step }: { data: Inspection; step: InspectionStep }) {
  const zh = useI18n().locale === "zh";
  const [state, setState] = useState("");
  const { work_id, generation, stage_id } = data.work_owner;
  async function save() {
    setState("saving");
    try {
      const digest = await getAppBridge().ExportFork(data.run_id, work_id, generation, stage_id, data.version, step.seq);
      setState(!digest || /^sha256:[a-f0-9]{64}$/.test(digest) ? digest : "failed");
    } catch { setState("failed"); }
  }
  return <div className="inspection-export">
    <button type="button" className="btn btn-sm" disabled={!!step.fork_gap || state === "saving"} onClick={save}>
      {zh ? "导出脱敏分叉" : "Export redacted fork"}
    </button>{" "}
    {step.fork_gap ? <span>{zh ? "无法复现" : "Cannot reproduce"} · {step.fork_gap}</span> :
      <span>{zh ? "仅导出截至此步的调用摘要，默认离线重放。" : "Call digests through this step. Offline replay by default."}</span>}
    {state === "failed" ? <p role="alert">{zh ? "导出失败，请刷新记录并选择新文件。" : "Export failed. Refresh and choose a new file."}</p> :
      state.startsWith("sha256:") && <p role="status"><code>{state}</code></p>}
  </div>;
}
