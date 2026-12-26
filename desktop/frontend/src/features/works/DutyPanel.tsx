import { useState } from "react";
import type { IncidentHandoff } from "../../bridge/incident";
import { useI18n } from "../../i18n/I18nProvider";
import { useConnection } from "../connect/ConnectionContext";

interface Props {
  duty: NonNullable<IncidentHandoff["duty"]>;
  times: IncidentHandoff["symptom_seconds"];
  busy: boolean;
  readOnly: boolean;
  submit: (command: Record<string, unknown>) => void;
}

const roles = ["commander", "operations", "communications"] as const;
const milestones = ["detection", "acknowledgement", "mitigation", "sustained_recovery"] as const;

function instant(data: FormData, key: string) {
  const value = data.get(key);
  return value ? new Date(String(value)).toISOString() : undefined;
}

export function DutyPanel({ duty, times, busy, readOnly, submit }: Props) {
  const { t, locale } = useI18n();
  const { whoami, offline } = useConnection();
  const [review, setReview] = useState(false);
  const { impact, notice } = duty;
  const subject = whoami?.subject;
  const grants = whoami?.roles ?? [];
  const canAct = !offline && !!subject && (grants.includes("operator") || grants.includes("admin"));
  const operator = canAct && !readOnly;
  const canResolve = canAct && (grants.includes("approver") || grants.includes("admin"));
  const reviewer = canResolve && !readOnly;
  const commander = operator && duty.roles.commander?.owner === subject;
  const editor = commander || (operator && duty.roles.communications?.owner === subject);
  const unknown = t("common.unknown");
  const date = (value?: string) => value ? new Date(value).toLocaleString(locale) : unknown;
  function send(operation: string, fields: Record<string, unknown> = {}) {
    submit({ generation: duty.generation, operation, ...fields });
  }

  return (
    <section className="works-handoff works-duty">
      <h4>{t("duty.title")}</h4>
      <dl>
        <div><dt>{t("duty.severity")}</dt><dd>{duty.severity ?? unknown}</dd></div>
        <div><dt>{t("duty.impact")}</dt><dd>{impact
          ? [impact.affected + " / " + impact.total, impact.region, impact.customer_tier].filter(Boolean).join(" · ")
          : unknown}</dd></div>
        {duty.ack_due && <div><dt>{t("duty.ack")}</dt><dd>{date(duty.ack_due)}</dd></div>}
        <div><dt>{t("duty.update")}</dt><dd>{date(duty.next_update)}</dd></div>
      </dl>
      {duty.escalations?.length ? (
        <strong>{t("duty.escalations")} {duty.escalate_to} · {duty.escalations.join(", ")}</strong>
      ) : null}
      <fieldset disabled={busy}>
        {roles.map((role) => {
          const assignment = duty.roles[role];
          const mine = operator && assignment?.owner === subject;
          return (
            <div className="works-duty__role" key={role}>
              <b>{t(`duty.${role}`)}</b>
              <span>{assignment?.owner ?? t("duty.unassigned")}</span>
              {operator && !assignment && (
                <button type="button" className="btn btn-sm" onClick={() => send("claim", { role })}>{t("duty.claim")}</button>
              )}
              {assignment?.to ? (
                <>
                  <span>→ {assignment.to} · {date(assignment.deadline)}</span>
                  {operator && assignment.to === subject && (
                    <button type="button" className="btn btn-sm" onClick={() => send("accept", { role, ref: assignment.offer_id })}>{t("duty.accept")}</button>
                  )}
                  {mine && <button type="button" className="btn btn-sm" onClick={() => send("withdraw", { role, ref: assignment.offer_id })}>{t("duty.withdraw")}</button>}
                </>
              ) : mine && (
                <form onSubmit={(event) => {
                  event.preventDefault();
                  send("offer", { role, to: String(new FormData(event.currentTarget).get("to")).trim() });
                }}>
                  <input name="to" aria-label={t("duty.to")} placeholder={t("duty.to")} required maxLength={200} />
                  <button className="btn btn-sm">{t("duty.offer")}</button>
                </form>
              )}
            </div>
          );
        })}
        {editor && (
          <form onSubmit={(event) => {
            event.preventDefault();
            send("update", { next_update: instant(new FormData(event.currentTarget), "next") });
          }}>
            <label>{t("duty.update")}<input name="next" type="datetime-local" required /></label>
            <button className="btn btn-sm">{t("duty.schedule")}</button>
          </form>
        )}
        {times && (
          <details open>
            <summary>{t("duty.elapsed")}</summary>
            <span>{t("duty.symptom")} {date(duty.first_symptom_at)} · {t("duty.detected")} {date(duty.detected_at)}</span>
            <dl>
              {milestones.map((key) => (
                <div key={key}><dt>{t(`duty.${key}`)}</dt><dd>{times[key]?.toLocaleString(locale) ?? unknown}</dd></div>
              ))}
            </dl>
          </details>
        )}
        {(commander || (operator && duty.roles.operations?.owner === subject)) && (
          <details>
            <summary>{t("duty.measure")}</summary>
            <form onSubmit={(event) => {
              event.preventDefault();
              const data = new FormData(event.currentTarget);
              send("measure", { impact: {
                affected: Number(data.get("affected")), total: Number(data.get("total")),
                region: String(data.get("region")).trim(), customer_tier: String(data.get("tier")).trim(),
                first_symptom_at: instant(data, "symptom"), detected_at: instant(data, "detected"),
              } });
            }}>
              <label>{t("duty.affected")}<input name="affected" type="number" min={0} required defaultValue={impact?.affected} /></label>
              <label>{t("duty.total")}<input name="total" type="number" min={1} required defaultValue={impact?.total} /></label>
              <label>{t("duty.region")}<input name="region" maxLength={200} defaultValue={impact?.region} /></label>
              <label>{t("duty.tier")}<input name="tier" maxLength={200} defaultValue={impact?.customer_tier} /></label>
              <label>{t("duty.symptom")}<input name="symptom" type="datetime-local" step="1" /></label>
              <label>{t("duty.detected")}<input name="detected" type="datetime-local" step="1" /></label>
              <button className="btn btn-sm">{t("duty.measure")}</button>
            </form>
          </details>
        )}
        {(editor || notice) && <h4>{t("duty.notice")}</h4>}
        {notice && (
          <>
            <p>{notice.body}</p>
            <p>{t(`duty.${notice.status}`)} · {notice.author} {notice.approver && "→ " + notice.approver} · <code>{notice.id}</code></p>
            {reviewer && notice.author !== subject && notice.status === "draft" && (
              review ? (
                <button type="button" className="btn btn-sm" onClick={() => send("publish", { ref: notice.id })}>{t("duty.publish")}</button>
              ) : (
                <button type="button" className="btn btn-sm" onClick={() => setReview(true)}>{t("duty.review")}</button>
              )
            )}
            {(editor || reviewer) && ["queued", "draft"].includes(notice.status) && (
              <button type="button" className="btn btn-sm" onClick={() => send("retract", { ref: notice.id })}>{t("duty.retract")}</button>
            )}
            {canResolve && subject !== notice.author && notice.status === "unknown" && (
              <>
                <button type="button" className="btn btn-sm" onClick={() => send("resolve_notice", { ref: notice.id, resolution: "delivered" })}>{t("duty.confirmed")}</button>
                <button type="button" className="btn btn-sm" onClick={() => send("resolve_notice", { ref: notice.id, resolution: "failed" })}>{t("duty.undelivered")}</button>
              </>
            )}
          </>
        )}
        {editor && (!notice || ["cancelled", "revoked", "delivered", "failed"].includes(notice.status)) && (
          <form onSubmit={(event) => {
            event.preventDefault();
            send("draft", { template: new FormData(event.currentTarget).get("template") });
          }}>
            <select name="template" aria-label={t("duty.notice")}>
              {(["investigating", "mitigating", "monitoring"] as const).map((key) => (
                <option value={key} key={key}>{t(`duty.${key}`)}</option>
              ))}
            </select>
            <button className="btn btn-sm">{t("duty.prepare")}</button>
          </form>
        )}
      </fieldset>
    </section>
  );
}
