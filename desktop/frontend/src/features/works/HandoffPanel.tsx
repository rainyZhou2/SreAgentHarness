import type { IncidentHandoff } from "../../bridge/incident";
import { useI18n } from "../../i18n/I18nProvider";
import { en, type MessageKey } from "../../i18n/messages";
import { workStatusKey } from "../../lib/status";

interface Props {
  incident: IncidentHandoff;
  refreshing: boolean;
  onRefresh: () => void;
}

export function HandoffPanel({ incident, refreshing, onRefresh }: Props) {
  const { t, locale } = useI18n();
  const { handoff, projected_at } = incident;
  function label(code: string) {
    const key = `handoff.${code}`;
    return key in en ? t(key as MessageKey) : code;
  }
  const checks = handoff.incomplete && !handoff.checks.includes("READ_FULL_HISTORY")
    ? ["READ_FULL_HISTORY", ...handoff.checks]
    : handoff.checks;

  return (
    <section className="works-handoff">
      <header>
        <h4>{t("handoff.title")}</h4>
        <time dateTime={projected_at}>{new Date(projected_at).toLocaleString(locale)}</time>
        <button type="button" className="btn btn-sm" onClick={onRefresh} disabled={refreshing}>
          {t("common.refresh")}
        </button>
      </header>
      <dl>
        <div><dt>{t("handoff.recovery")}</dt><dd>{label(incident.recovery.status)}</dd></div>
        <div><dt>{t("handoff.rca")}</dt><dd>{label(incident.rca.status)}</dd></div>
        <div><dt>{t("handoff.review")}</dt><dd>{label(incident.postmortem.status)}</dd></div>
      </dl>
      {checks.length > 0 && (
        <ol>
          {checks.map((code) => (
            <li key={code}>
              {code === "READ_FULL_HISTORY" ? <strong>{label(code)}</strong> : label(code)}
            </li>
          ))}
        </ol>
      )}
      {handoff.actions?.length ? (
        <details open>
          <summary>{t("handoff.actions")} ({handoff.actions.length})</summary>
          <ul>
            {handoff.actions.map((item) => (
              <li key={item.action_id}>
                {item.name} · {item.state} · <code>{item.work_id} / {item.action_id}</code>
              </li>
            ))}
          </ul>
        </details>
      ) : null}
      {handoff.follow_ups?.length ? (
        <details open>
          <summary>{t("handoff.followUps")} ({handoff.follow_ups.length})</summary>
          <ul>
            {handoff.follow_ups.map((item) => (
              <li key={item.work_id}>
                {item.overdue && <strong>{t("handoff.overdue")} · </strong>}
                {item.title || item.work_id} · {t(workStatusKey(item.status))} ·{" "}
                {item.owner ?? t("handoff.unassigned")} ·{" "}
                {item.due ? new Date(item.due).toLocaleString(locale) : t("handoff.noDeadline")}
                {item.title && <> · <code>{item.work_id}</code></>}
              </li>
            ))}
          </ul>
        </details>
      ) : null}
    </section>
  );
}
