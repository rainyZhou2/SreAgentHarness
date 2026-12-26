import { useState } from "react";
import { useConnection } from "../connect/ConnectionContext";
import type { IncidentHandoff } from "../../bridge/incident";
import { useI18n } from "../../i18n/I18nProvider";
import { en, type MessageKey } from "../../i18n/messages";
import { workStatusKey } from "../../lib/status";

export interface AssignmentRequest {
  id: string;
  version: number;
  type: "reassign" | "reopen";
  assignment: { generation: number; owner: string; due: string; success?: Record<string, unknown> };
}

interface Props {
  assign: (request: AssignmentRequest) => void;
  incident: IncidentHandoff;
  refreshing: boolean;
  onRefresh: () => void;
}

export function HandoffPanel({ incident, refreshing, onRefresh, assign }: Props) {
  const { t, locale } = useI18n();
  const { handoff, projected_at, remediation, rca } = incident;
  const { whoami, offline } = useConnection();
  const roles = whoami?.roles ?? [];
  const canAssign = !offline && !!whoami?.subject && (roles.includes("admin") ||
    (roles.includes("operator") && roles.includes("approver")));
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
        {remediation && <div><dt>{t("handoff.accepted")}</dt>
          <dd>{remediation.total ? `${remediation.accepted} / ${remediation.total}` : t("handoff.noItems")}</dd>
        </div>}
      </dl>
      {rca.candidates?.map((item) => (
        <details open className="works-investigation" key={`${item.work_id}-${item.hypothesis_key}`}>
          <summary><span>{item.statement}</span> · {label(item.verdict ?? "INVESTIGATING")}</summary>
          {item.category && <>{label(item.category)} · </>}<code>{item.work_id}</code>
          {(["supporting", "refuting"] as const).map((side) => (
            <div key={side}>
              <b>{t(`handoff.${side}`)}</b>
              {item[side]?.length ? (
                <ul>{item[side].map((obs) => (
                  <li key={obs.id}>
                    {obs.summary && <span>{obs.summary}</span>} {obs.source} · <code>{obs.id}</code> · {label(obs.state)}
                    {obs.relation && <> · {label(obs.relation)}</>}
                    <div>{t("handoff.captured")} <time dateTime={obs.captured_at}>{new Date(obs.captured_at).toLocaleString(locale)}</time>
                      {" · "}{obs.expires_at
                        ? <>{t("handoff.expires")} <time dateTime={obs.expires_at}>{new Date(obs.expires_at).toLocaleString(locale)}</time></>
                        : <span>{t("handoff.noExpiry")}</span>}
                    </div>
                  </li>
                ))}</ul>
              ) : <span> · {t("handoff.none")}</span>}
            </div>
          ))}
          {item.gaps?.length ? <strong>{t("handoff.gaps")} · {item.gaps.map(label).join(" · ")}</strong> : null}
          {item.read_only_checks?.length ? <div><b>{t("handoff.checkPlan")}</b>
            <ol>{item.read_only_checks.map((check) => (
              <li key={check.tool}>
                <code>{check.tool}</code> · <time dateTime={check.planned_at}>{new Date(check.planned_at).toLocaleString(locale)}</time>
                {check.signals?.length ? <> · {check.signals.join(" · ")}</> : null}
              </li>
            ))}</ol>
          </div> : null}
          {item.next_checks?.length ? <div>{t("handoff.nextChecks")}
            <ol>{item.next_checks.map((check, index) => <li key={index}>{check}</li>)}</ol>
          </div> : null}
          {item.truncated && <strong>{label("READ_FULL_HISTORY")}</strong>}
        </details>
      ))}
      {rca.candidates_truncated && <strong>{label("READ_FULL_HISTORY")}</strong>}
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
                {item.high_risk && <strong> · {t("handoff.highRisk")}</strong>}
                {canAssign && item.needs_assignment && item.version && item.generation && (
                  <AssignmentForm key={item.version} item={item} disabled={refreshing} assign={assign} />
                )}
              </li>
            ))}
          </ul>
        </details>
      ) : null}
    </section>
  );
}

type FollowUp = NonNullable<IncidentHandoff["handoff"]["follow_ups"]>[number];

function AssignmentForm({ item, disabled, assign }: {
  item: FollowUp; disabled: boolean; assign: Props["assign"];
}) {
  const { t } = useI18n();
  const [invalid, setInvalid] = useState(false);
  const reopen = ["SUCCEEDED", "CANCELLED", "FAILED"].includes(item.status);
  return (
    <form className="works-assignment" onSubmit={(event) => {
      event.preventDefault();
      if (disabled || !item.version || !item.generation) return;
      const fields = new FormData(event.currentTarget);
      const owner = String(fields.get("owner")).trim();
      const due = new Date(String(fields.get("due")));
      let success: Record<string, unknown> | undefined;
      if (item.needs_goal) {
        try {
          const value: unknown = JSON.parse(String(fields.get("goal")));
          if (!value || typeof value !== "object" || Array.isArray(value)) throw new Error();
          success = value as Record<string, unknown>;
        } catch {
          setInvalid(true);
          return;
        }
      }
      if (!owner || !Number.isFinite(due.getTime()) || ((reopen || item.overdue) &&
          owner.toLowerCase() === item.owner?.toLowerCase())) {
        setInvalid(true);
        return;
      }
      setInvalid(false);
      assign({ id: item.work_id, version: item.version, type: reopen ? "reopen" : "reassign",
        assignment: { generation: item.generation, owner, due: due.toISOString(), ...(success && { success }) } });
    }}>
      <label>{t("handoff.newOwner")}<input name="owner" required maxLength={128} /></label>
      <label>{t("handoff.newDue")}<input name="due" required type="datetime-local" /></label>
      {item.needs_goal && <label>{t("handoff.goal")}<textarea name="goal" required maxLength={32000} /></label>}
      <button className="btn btn-sm" disabled={disabled} type="submit">{t(reopen ? "handoff.reopen" : "handoff.reassign")}</button>
      {invalid && <strong role="alert">{t("handoff.invalid")}</strong>}
    </form>
  );
}
