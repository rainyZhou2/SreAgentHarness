import { useState } from "react";

import type { IncidentHandoff } from "../../bridge/incident";
import { useI18n } from "../../i18n/I18nProvider";

type RCA = IncidentHandoff["rca"];
type Candidate = NonNullable<RCA["candidates"]>[number];
type Observation = NonNullable<Candidate["supporting"]>[number];
type Label = (code: string) => string;

function ObservationRow({ item, label }: { item: Observation; label: Label }) {
  const { t, locale } = useI18n();
  const time = (value?: string) => value
    ? <time dateTime={value} title={value}>{new Date(value).toLocaleString(locale)}</time> : "—";
  return (
    <li>
      {item.summary && <span>{item.summary}</span>}
      <div className="works-observation__source">
        <span className={item.state === "valid" ? "chip" : "chip chip--warning"}>{label(item.state)}</span>
        {item.relation && <span>{label(item.relation)}</span>}
        <span>{item.source}</span>
        <code>{item.id}</code>
      </div>
      {(item.occurred_from || item.occurred_to) && (
        <div className="note" role="group" aria-label={t("handoff.window")}>
          {t("handoff.window")} {time(item.occurred_from)} – {time(item.occurred_to)}
        </div>
      )}
      <div className="note">
        {t("handoff.captured")} {time(item.captured_at)} · {item.expires_at
          ? <>{t("handoff.expires")} {time(item.expires_at)}</>
          : <span>{t("handoff.noExpiry")}</span>}
      </div>
    </li>
  );
}

function matches(item: Candidate, query: string, label: Label) {
  if (!query) return true;
  const text = [item.work_id, item.hypothesis_key, item.statement, item.category, item.verdict,
    ...item.gaps ?? [], ...item.gaps?.map(label) ?? []];
  if (text.join(" ").toLowerCase().includes(query)) return true;
  return [...item.supporting ?? [], ...item.refuting ?? []].some((obs) =>
    [obs.id, obs.source, obs.summary, obs.state, label(obs.state), obs.relation].join(" ").toLowerCase().includes(query));
}

export function IncidentEvidence({ rca, label }: { rca: RCA; label: Label }) {
  const { t, locale } = useI18n();
  const [search, setSearch] = useState("");
  const [filter, setFilter] = useState("all");
  const candidates = rca.candidates ?? [];
  const query = search.trim().toLowerCase();
  const matchesFilter = candidates.filter((item) =>
    (filter === "all" || (filter === "gaps" ? item.gaps?.length : item.refuting?.length)) &&
    matches(item, query, label));
  if (!candidates.length && !rca.candidates_truncated) return null;
  return (
    <section className="works-evidence" data-work-section="evidence" tabIndex={-1} aria-label={t("handoff.evidence")}>
      <h4>{t("handoff.evidence")}</h4>
      <div className="works-filters">
        <select value={filter} aria-label={t("handoff.filter")} onChange={(e) => setFilter(e.target.value)}>
          <option value="all">{t("handoff.all")}</option>
          <option value="refuting">{t("handoff.hasRefuting")}</option>
          <option value="gaps">{t("handoff.hasGaps")}</option>
        </select>
        <input type="search" value={search} maxLength={160} onChange={(e) => setSearch(e.target.value)}
          aria-label={t("handoff.search")} placeholder={t("handoff.search")} />
        <span role="status">{matchesFilter.length} / {candidates.length}</span>
      </div>
      {rca.candidates_truncated && <strong>{label("READ_FULL_HISTORY")}</strong>}
      {!matchesFilter.length && <p className="note">{t("handoff.noMatches")}</p>}
      {matchesFilter.map((item, index) => (
        <details open={index === 0} className="works-investigation" key={JSON.stringify([item.work_id, item.hypothesis_key])}>
          <summary>
            <span>{item.statement}</span> · {label(item.verdict ?? "INVESTIGATING")}
            {item.truncated && <strong> · {label("READ_FULL_HISTORY")}</strong>}
          </summary>
          <div className="note">
            {item.category && <>{label(item.category)} · </>}<code>{item.work_id} / {item.hypothesis_key}</code>
          </div>
          {item.gaps?.length ? (
            <div className="works-evidence__gaps">
              <b>{t("handoff.gaps")}</b>
              {item.gaps.map((gap) => <span key={gap}>{label(gap)}</span>)}
            </div>
          ) : null}
          <div className="works-observations">
            {(["supporting", "refuting"] as const).map((side) => (
              <div key={side} data-side={side}>
                <b>{t(`handoff.${side}`)} · {item[side]?.length ?? 0}</b>
                {item[side]?.length ? (
                  <ul>{item[side].map((obs) => <ObservationRow key={obs.id} item={obs} label={label} />)}</ul>
                ) : <p className="note">{t("handoff.none")}</p>}
              </div>
            ))}
          </div>
          {item.read_only_checks?.length ? <div><b>{t("handoff.checkPlan")}</b>
            <ol>{item.read_only_checks.map((check) => (
              <li key={check.tool}>
                <code>{check.tool}</code> · <time dateTime={check.planned_at}>{new Date(check.planned_at).toLocaleString(locale)}</time>
                {check.signals?.length ? <> · {check.signals.join(" · ")}</> : null}
              </li>
            ))}</ol>
          </div> : null}
          {item.next_checks?.length ? <div>{t("handoff.nextChecks")}
            <ol>{item.next_checks.map((check, i) => <li key={i}>{check}</li>)}</ol>
          </div> : null}
        </details>
      ))}
    </section>
  );
}
