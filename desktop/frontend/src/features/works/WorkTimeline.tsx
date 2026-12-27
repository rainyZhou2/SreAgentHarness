import { useMemo, useState } from "react";

import type { WorkHistory } from "../../bridge/workflow";
import { useI18n } from "../../i18n/I18nProvider";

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
  "work.action_reconciled": ["Action reconciled", "核查操作结果"],
  "action.state_changed": ["Action state changed", "操作状态变更"],
  "work.decision_adjudicated": ["Hypotheses assessed", "假设已裁决"],
  "work.reproduction_measured": ["Reproduction measured", "复现测量"],
  "work.evidence_planned": ["Evidence collection planned", "规划取证"],
  "work.command_applied": ["Command applied", "命令生效"],
  "work.wake": ["Wake-up", "唤醒任务"],
  "work.child_created": ["Child task created", "创建子任务"],
  "work.child_completed": ["Child task completed", "子任务完成"],
  "work.children_started": ["Child tasks started", "子任务开始"],
  "work.queue_changed": ["Queue changed", "队列变更"],
  "incident.duty_changed": ["On-call duty changed", "值班变更"],
  "incident.reviewed": ["Incident reviewed", "事故已复核"],
  dispatched: ["Dispatched", "已下发"],
  verdict: ["Goal evaluation", "目标评估"],
};

const categories = ["all", "work", "actions", "evidence", "verification", "duty"] as const;
type Category = Exclude<typeof categories[number], "all">;
type Entry = {
  at: string;
  type: string;
  category: Category;
  summary: string;
  generation?: number;
  seq?: number;
  id?: string;
  count: number;
};
const pageSize = 40;

function category(type: string): Category {
  if (type.startsWith("work.action_") || type.startsWith("action.")) return "actions";
  if (type.startsWith("incident.")) return "duty";
  if (type === "work.confirmed" || type.startsWith("outcome.")) return "verification";
  if (["work.event_attached", "work.decision_adjudicated", "work.evidence_planned", "work.reproduction_measured"].includes(type)) return "evidence";
  return "work";
}

function timeline({ events, plans, outcomes }: WorkHistory) {
  const entries: Entry[] = [];
  for (const event of events) {
    const fields = ["type", "subject_ref", "stage_id", "action_id", "action", "target", "evidence_id",
      "from", "to", "verdict", "state", "decision", "reason"];
    const parts = fields.map((key) => event.payload?.[key])
      .filter((value) => typeof value === "number" || (typeof value === "string" && value));
    if (event.actor_type === "user" && event.actor_id) parts.push(event.actor_id);
    const generation = event.payload?.generation;
    entries.push({
      at: event.occurred_at, type: event.type, category: category(event.type), count: 1,
      seq: event.work_seq, id: event.event_id,
      summary: parts.join(" · ").slice(0, 500),
      generation: typeof generation === "number" ? generation : undefined,
    });
  }
  for (const plan of Object.values(plans)) {
    if (!plan.dispatched_at) continue;
    entries.push({
      at: plan.dispatched_at, type: "dispatched", category: "actions", count: 1,
      generation: plan.generation, id: plan.id,
      summary: [plan.action_name, plan.target_ref].filter(Boolean).join(" → "),
    });
  }
  for (const item of outcomes) {
    entries.push({
      at: item.evaluated_at, type: "verdict", category: "verification", count: 1, id: item.id,
      generation: item.generation, summary: [item.stage, item.verdict, ...(item.missing ?? [])].filter(Boolean).join(" · "),
    });
  }
  const merged: Entry[] = [];
  for (const row of entries.sort((a, b) => Date.parse(a.at) - Date.parse(b.at) ||
    (a.seq ?? Infinity) - (b.seq ?? Infinity))) {
    const last = merged.at(-1);
    if (last && row.type === "work.event_attached" && !row.id && !last.id && !row.seq && !last.seq &&
        last.type === row.type && last.at === row.at && last.summary === row.summary && last.generation === row.generation) {
      last.count++;
    } else merged.push(row);
  }
  return merged;
}

export function WorkTimeline({ history, eventsUnavailable }: { history: WorkHistory; eventsUnavailable: boolean }) {
  const { t, locale } = useI18n();
  const [filter, setFilter] = useState("all");
  const [search, setSearch] = useState("");
  const [limit, setLimit] = useState(pageSize);
  const rows = useMemo(() => timeline(history), [history]);
  const query = search.trim().toLowerCase();
  const label = (type: string) => eventNames[type]?.[locale === "zh" ? 1 : 0] ?? type;
  const visible = rows.filter((row) => (filter === "all" || row.category === filter) &&
    (!query || [row.type, label(row.type), row.summary, row.id, row.at].join(" ").toLowerCase().includes(query)));
  const clock = useMemo(() => new Intl.DateTimeFormat(locale, { dateStyle: "short", timeStyle: "medium", hourCycle: "h23" }), [locale]);
  return (
    <section data-work-section="timeline" aria-label={t("timeline.title")} tabIndex={-1}>
      <h4>{t("timeline.title")}</h4>
      {eventsUnavailable && <p className="note note--warning">{t("timeline.unavailable")}</p>}
      {history.atHistoryLimit && <p className="note note--warning">{t("timeline.limited")}</p>}
      {!!rows.length && (
        <div className="works-filters">
          <select aria-label={t("timeline.category")} value={filter}
            onChange={(e) => { setFilter(e.target.value); setLimit(pageSize); }}>
            {categories.map((value) => <option key={value} value={value}>{t(`timeline.${value}`)}</option>)}
          </select>
          <input type="search" value={search} maxLength={160} aria-label={t("timeline.search")} placeholder={t("timeline.search")}
            onChange={(e) => { setSearch(e.target.value); setLimit(pageSize); }} />
          <span role="status">{visible.length} / {rows.length}</span>
        </div>
      )}
      {!visible.length && (!eventsUnavailable || !!rows.length) && (
        <p className="note">{t(rows.length ? "timeline.noMatches" : "timeline.empty")}</p>
      )}
      <ol className="works-timeline">
        {visible.slice(0, limit).map((item, index) => (
          <li key={index} data-kind={item.category}>
            <time dateTime={item.at} title={item.at}>{clock.format(new Date(item.at))}</time>
            <div>
              <strong>{label(item.type)}</strong> {item.summary}
              {item.count > 1 && <span className="chip">×{item.count}</span>}
              <div className="note">
                {item.seq !== undefined && <span>#{item.seq} </span>}
                {item.generation !== undefined && <span>{t("timeline.generation", { value: item.generation })} </span>}
                {item.id && <code>{item.id}</code>}
              </div>
            </div>
          </li>
        ))}
      </ol>
      {visible.length > limit && (
        <button type="button" className="btn btn-sm" onClick={() => setLimit(limit + pageSize)}>{t("timeline.more")}</button>
      )}
    </section>
  );
}
