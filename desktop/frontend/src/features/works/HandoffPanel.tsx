import { useState } from "react";
import { useConnection } from "../connect/ConnectionContext";
import type { IncidentHandoff } from "../../bridge/incident";
import { useI18n } from "../../i18n/I18nProvider";
import { en, type MessageKey } from "../../i18n/messages";
import { workStatusKey } from "../../lib/status";
import { IncidentEvidence } from "./IncidentEvidence";

export interface AssignmentRequest {
  id: string;
  version: number;
  type: "reassign" | "reopen";
  assignment: { generation: number; owner: string; due: string; success?: Record<string, unknown> };
}

interface Props {
  assign: (request: AssignmentRequest) => void;
  incident: IncidentHandoff;
  changeEffect?: string;
  refreshing: boolean;
  onRefresh: () => void;
}

export function HandoffPanel({ incident, changeEffect, refreshing, onRefresh, assign }: Props) {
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
    <section className="works-handoff" data-work-section="handoff" tabIndex={-1}>
      <header>
        <h4>{t("handoff.title")}</h4>
        <time dateTime={projected_at}>{new Date(projected_at).toLocaleString(locale)}</time>
        <button type="button" className="btn btn-sm" onClick={onRefresh} disabled={refreshing}>
          {t("common.refresh")}
        </button>
      </header>
      <dl className="works-handoff__status" role="group" aria-label={t("handoff.response")}>
        <div><dt>{t("handoff.recovery")}</dt><dd data-verdict={incident.recovery.status}>{label(incident.recovery.status)}</dd></div>
        <div><dt>{t("works.attr.applied")}</dt><dd>
          {changeEffect ? label(changeEffect) : t("common.notAvailable")}
          {handoff.actions?.slice(0, 2).map((a) => <div key={a.action_id}>{a.name} · {a.state}</div>)}
          {handoff.actions && handoff.actions.length > 2 && <div>+{handoff.actions.length - 2}</div>}
        </dd></div>
        <div><dt>{t("handoff.owners")}</dt><dd>
          {(["commander", "operations"] as const).map((role) => (
            <div key={role}>{t(`duty.${role}`)} · {incident.duty?.roles[role]?.owner ?? t("common.unknown")}</div>
          ))}
        </dd></div>
        <div><dt>{t("handoff.outstanding")}</dt><dd>{checks.length}{handoff.incomplete && " +"}</dd></div>
      </dl>
      <dl className="works-handoff__status">
        <div><dt>{t("handoff.rca")}</dt><dd data-verdict={incident.rca.status}>{label(incident.rca.status)}</dd></div>
        <div><dt>{t("handoff.review")}</dt><dd>{label(incident.postmortem.status)}</dd></div>
        {remediation && <div><dt>{t("handoff.accepted")}</dt>
          <dd>{remediation.total ? `${remediation.accepted} / ${remediation.total}` : t("handoff.noItems")}</dd>
        </div>}
      </dl>
      {incident.recovery.outcome && <RecoveryCheck outcome={incident.recovery.outcome} />}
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
      <IncidentEvidence rca={rca} label={label} />
    </section>
  );
}

function RecoveryCheck({ outcome }: { outcome: NonNullable<IncidentHandoff["recovery"]["outcome"]> }) {
  const { t, locale } = useI18n();
  return (
    <section className="works-recovery" aria-label={t("handoff.check")}>
      <h4>{t("handoff.check")}</h4>
      <div>
        <b>{outcome.verdict}</b>
        {outcome.raw_verdict && outcome.raw_verdict !== outcome.verdict && (
          <> · {t("handoff.rawVerdict")} <code>{outcome.raw_verdict}</code></>
        )}
        {" · "}<time dateTime={outcome.evaluated_at}>{new Date(outcome.evaluated_at).toLocaleString(locale)}</time>
      </div>
      {outcome.satisfied_since && (
        <div>{t("handoff.holding")} <time dateTime={outcome.satisfied_since}>{new Date(outcome.satisfied_since).toLocaleString(locale)}</time></div>
      )}
      {outcome.reasons?.map((reason, index) => <p key={index}>{reason}</p>)}
      <div className="note">
        <code>{outcome.work_id}</code>
        {outcome.evaluation_id && <> / <code>{outcome.evaluation_id}</code></>}
      </div>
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
