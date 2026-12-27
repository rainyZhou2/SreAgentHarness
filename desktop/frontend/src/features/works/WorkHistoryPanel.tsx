import type { WorkSummary } from "../../bridge/types";
import type { WorkHistory } from "../../bridge/workflow";
import { useI18n } from "../../i18n/I18nProvider";
import { formatCost, formatDateTime } from "../../lib/format";
import { isClosed } from "./WorkControls";

const priority: Record<string, number> = {
  SUPPORTED: 0,
  CHALLENGED: 1,
  OPEN: 2,
  INCONCLUSIVE: 3,
  REFUTED: 4,
};
const eventNames: Record<string, [string, string]> = {
  "work.created": ["Work created", "创建任务"],
  "work.started": ["Work started", "开始任务"],
  "work.status_changed": ["Status changed", "状态变更"],
  "work.event_attached": ["Signal attached", "关联信号"],
  "work.runs_started": ["Investigation started", "开始调查"],
  "work.stage_completed": ["Stage completed", "阶段完成"],
  "work.stage_failed": ["Stage failed", "阶段失败"],
  "work.action_proposed": ["Action proposed", "提出操作"],
  "work.action_executed": ["Action executed", "执行操作"],
  "work.blocked": ["Work blocked", "任务受阻"],
  "work.confirmed": ["Human confirmation", "人工确认"],
  "work.replanned": ["Replanned", "重新规划"],
  "work.goal_amended": ["Goal amended", "目标已更新"],
  "work.watch_fired": ["Wait satisfied", "等待条件满足"],
  dispatched: ["Dispatched", "已下发"],
  verdict: ["Verdict", "结论"],
};

function timeline({ events, plans, outcomes }: WorkHistory) {
  type Entry = { at: string; type: string; summary: string; actor?: string; count: number; until?: string };
  const entries: Entry[] = [];
  for (const event of events) {
    if (event.type === "work.wake" || event.type === "work.command_applied") continue;
    const summary = [
      "type",
      "subject_ref",
      "stage_id",
      "from",
      "to",
      "verdict",
      "state",
      "decision",
      "reason",
      "error",
      "comment",
    ]
      .map((key) => event.payload?.[key])
      .filter((value) => typeof value === "number" || (typeof value === "string" && !!value))
      .join(" · ");
    entries.push({
      at: event.occurred_at,
      type: event.type,
      count: 1,
      summary: summary.length > 240 ? summary.slice(0, 239) + "…" : summary,
      actor: event.actor_type === "user" ? event.actor_id : undefined,
    });
  }
  for (const action of Object.values(plans)) {
    if (action.dispatched_at)
      entries.push({
        at: action.dispatched_at,
        type: "dispatched",
        count: 1,
        summary: [action.action_name, action.target_ref].filter(Boolean).join(" → ") || action.id,
      });
  }
  let previous = "";
  for (const outcome of [...outcomes].reverse()) {
    if (outcome.verdict === previous) continue;
    previous = outcome.verdict;
    entries.push({ at: outcome.evaluated_at, type: "verdict", summary: outcome.verdict, count: 1 });
  }
  const merged: Entry[] = [];
  for (const row of entries.sort((a, b) => Date.parse(a.at) - Date.parse(b.at))) {
    const last = merged.at(-1);
    if (last && last.type === row.type && last.actor === row.actor && last.summary === row.summary) {
      last.until = row.at;
      last.count++;
    } else merged.push(row);
  }
  return merged;
}

function Scorecard({ score, closed }: { score: NonNullable<WorkHistory["evaluation"]>; closed: boolean }) {
  const { locale } = useI18n();
  const zh = locale === "zh";
  const ratio =
    score.supported_conclusions === 0
      ? 1
      : score.supported_conclusions && score.grounded_conclusions !== undefined
        ? score.grounded_conclusions / score.supported_conclusions
        : undefined;
  const fields = [
    [zh ? "证据支持率" : "Grounding", ratio === undefined ? "—" : Math.round(ratio * 100) + "%"],
    [
      zh ? "已应用 / 已提议" : "Applied / proposed",
      `${score.actions_applied ?? "—"} / ${score.actions_proposed ?? "—"}`,
    ],
    [zh ? "规则违规" : "Rule violations", score.rule_violations],
    [zh ? "未解决影响" : "Unresolved effects", score.unresolved_effects],
    [
      zh ? "诊断耗时" : "Diagnosis time",
      score.diagnosis_seconds === undefined ? "—" : `${Math.round(score.diagnosis_seconds)}s`,
    ],
    [zh ? "运行 / 工具调用" : "Runs / tool calls", `${score.runs ?? "—"} / ${score.tool_calls ?? "—"}`],
    [zh ? "费用" : "Cost", formatCost(score.cost_usd, locale) || "—"],
  ];
  return (
    <section>
      <h4>{zh ? "评分卡" : "Scorecard"}</h4>
      <p className={score.pass ? "note" : "note note--danger"}>
        {score.pass
          ? closed
            ? zh
              ? "通过"
              : "Passed"
            : zh
              ? "目前未发现失败项"
              : "No gate failed so far"
          : zh
            ? "未通过"
            : "Gates failed"}
        {score.failed_gates?.map((gate) => (
          <span key={gate} className="chip">
            {gate}
          </span>
        ))}
      </p>
      <dl className="works-score">
        {fields.map(([name, value]) => (
          <div key={name}>
            <dt>{name}</dt>
            <dd>{value ?? "—"}</dd>
          </div>
        ))}
      </dl>
    </section>
  );
}

export function WorkHistoryPanel({
  history,
  work,
  eventsUnavailable,
}: {
  history: WorkHistory;
  work: WorkSummary;
  eventsUnavailable: boolean;
}) {
  const { locale } = useI18n();
  const zh = locale === "zh";
  const outcomes = history.outcomes.filter(
    (item) => !item.generation || !work.generation || item.generation === work.generation,
  );
  const latest = outcomes[0];
  const rows = timeline(history);
  const hypotheses = [...history.hypotheses].sort(
    (a, b) => (priority[a.status] ?? 9) - (priority[b.status] ?? 9),
  );
  return (
    <>
      {latest && (
        <section>
          <h4>{zh ? "最近一次评估" : "Latest evaluation"}</h4>
          <p>
            <strong>{latest.verdict}</strong> · {latest.stage} {formatDateTime(latest.evaluated_at, locale)}
          </p>
          {latest.raw_verdict && latest.raw_verdict !== latest.verdict && (
            <p className="note">
              {zh ? "原始结论" : "Raw verdict"} · {latest.raw_verdict}
            </p>
          )}
          {latest.satisfied_since && (
            <p className="note">
              {zh ? "持续达标自" : "Holding since"} {formatDateTime(latest.satisfied_since, locale)}
            </p>
          )}
          {latest.objectives?.length ? (
            <table className="works-objectives">
              <tbody>
                {latest.objectives.map((item) => (
                  <tr key={item.id}>
                    <th>
                      {item.id}
                      {item.optional && (zh ? "（可选）" : " (optional)")}
                    </th>
                    <td>{item.verdict}</td>
                    <td>{item.value ?? item.observed ?? "—"}</td>
                    <td>{item.reason}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          ) : null}
          {latest.missing?.length ? (
            <p className="note">
              {zh ? "缺失数据" : "Missing data"} · {latest.missing.join(", ")}
            </p>
          ) : null}
          {outcomes.length > 1 && (
            <div className="works-verdicts" aria-label={zh ? "结论历史" : "Verdict history"}>
              {outcomes
                .slice(0, 60)
                .reverse()
                .map((item, index) => (
                  <span
                    key={index}
                    data-verdict={item.verdict}
                    title={`${item.verdict} · ${formatDateTime(item.evaluated_at, locale)}`}
                  />
                ))}
            </div>
          )}
        </section>
      )}
      {history.evaluation && <Scorecard score={history.evaluation} closed={isClosed(work.status)} />}
      {!!hypotheses.length && (
        <section>
          <h4>{zh ? "假设" : "Hypotheses"}</h4>
          {hypotheses.map((item, index) => (
            <div className="works-hypothesis" key={item.id ?? index}>
              <span className="chip">{item.status}</span>
              <span>{item.statement}</span>
              <span className="note">
                {item.supporting_evidence_refs?.length ?? 0} {zh ? "支持" : "for"} ·{" "}
                {item.refuting_evidence_refs?.length ?? 0} {zh ? "反对" : "against"}
              </span>
            </div>
          ))}
        </section>
      )}
      <section>
        <h4>{zh ? "时间线" : "Timeline"}</h4>
        {eventsUnavailable ? (
          <p className="note note--warning">{zh ? "无法读取任务事件。" : "Work events are unavailable."}</p>
        ) : (
          rows.length === 0 && <p className="note">{zh ? "暂无事件" : "No events yet."}</p>
        )}
        <ol className="works-timeline">
          {rows.map((item, index) => (
            <li key={index}>
              <time dateTime={item.at} title={item.at}>
                {formatDateTime(item.at, locale)}
              </time>
              <div>
                <strong>{eventNames[item.type]?.[zh ? 1 : 0] ?? item.type}</strong> {item.summary}{" "}
                {item.actor}
                {item.count > 1 && (
                  <span className="chip" title={formatDateTime(item.until, locale)}>
                    ×{item.count}
                  </span>
                )}
              </div>
            </li>
          ))}
        </ol>
      </section>
    </>
  );
}
