import { WorkTimeline } from "./WorkTimeline";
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

function Scorecard({ score, closed }: { score: NonNullable<WorkHistory["evaluation"]>; closed: boolean }) {
  const { locale } = useI18n();
  const zh = locale === "zh";
  const ratio =
    score.supported_conclusions && score.grounded_conclusions !== undefined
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
  const { locale, t } = useI18n();
  const zh = locale === "zh";
  const outcomes = history.outcomes.filter(
    (item) => !item.generation || !work.generation || item.generation === work.generation,
  );
  const latest = outcomes[0];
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
          {latest.observed_through && (
            <p className="note">{t("works.observedThrough")} {formatDateTime(latest.observed_through, locale)}</p>
          )}
          {!!latest.evidence_refs?.length && (
            <details className="work-plan">
              <summary>{t("works.evidenceRefs")} ({latest.evidence_refs.length})</summary>
              {latest.evidence_refs.map((ref) => <div key={ref}><code>{ref}</code></div>)}
            </details>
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
              {([["supporting", item.supporting_evidence_refs], ["refuting", item.refuting_evidence_refs]] as const)
                .map(([side, refs]) => refs?.length ? (
                  <details key={side} className="work-plan">
                    <summary>{t(`handoff.${side}`)}</summary>
                    {refs.map((ref) => <div key={ref}><code>{ref}</code></div>)}
                  </details>
                ) : null)}
            </div>
          ))}
        </section>
      )}
      <WorkTimeline history={history} eventsUnavailable={eventsUnavailable} />
    </>
  );
}
