import { useMutation, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";

import { bridge, getAppBridge } from "../../bridge/bridge";
import { toDesktopError } from "../../bridge/errors";
import type { ActionApprovalCard, WorkAction } from "../../bridge/types";
import { actionResponse, hasRole, type WorkHistory } from "../../bridge/workflow";
import { ErrorMessage } from "../../components/ui/ErrorState";
import { useI18n } from "../../i18n/I18nProvider";
import { formatDateTime } from "../../lib/format";
import { qk } from "../../lib/queryKeys";
import { useUiStore } from "../../state/uiStore";
import { useConnection } from "../connect/ConnectionContext";

type Decision = "approve" | "reject" | "inspect" | "applied" | "not_applied";

export function WorkActionControls({
  workID,
  generation,
  action,
  card,
  plan,
  busy,
}: {
  workID: string;
  generation: number | undefined;
  action: WorkAction;
  card?: ActionApprovalCard;
  plan?: WorkHistory["plans"][string];
  busy: boolean;
}) {
  const { locale, t } = useI18n();
  const zh = locale === "zh";
  const { whoami, scope, offline } = useConnection();
  const showNotice = useUiStore((state) => state.showNotice);
  const client = useQueryClient();
  const [comment, setComment] = useState("");
  const [finding, setFinding] = useState<"applied" | "not_applied" | null>(null);
  const operator = hasRole(whoami, "operator");
  const approver = hasRole(whoami, "approver");
  const hash = action.intent_hash ?? "";
  const waiting = action.state === "WAITING_APPROVAL";
  const unknown = action.state === "EFFECT_UNKNOWN" || action.state === "MANUAL_RECOVERY";
  const mismatched =
    !card ||
    !hash ||
    !plan ||
    card.action_id !== action.id ||
    card.intent_hash !== hash ||
    (card.state !== undefined && card.state !== action.state) ||
    (card.generation !== undefined && generation !== undefined && card.generation !== generation) ||
    (!!card.work_id && card.work_id !== workID) ||
    (!!card.target_ref && card.target_ref !== action.target) ||
    (!!card.action_name && card.action_name !== action.name);
  const expired = [plan?.expires_at, card?.expires_at].some(
    (expiry) => expiry && Date.parse(expiry) <= Date.now(),
  );
  const command = useMutation({
    mutationFn: async (decision: Decision) => {
      const note = comment.trim();
      const result =
        decision === "inspect"
          ? await getAppBridge().ReconcileAction(action.id)
          : decision === "applied" || decision === "not_applied"
            ? await getAppBridge().ResolveAction(action.id, decision === "applied", note)
            : await bridge.decideWorkAction(action.id, decision === "approve", hash, note);
      return actionResponse(result, action.id);
    },
    onSuccess: (state) => {
      setFinding(null);
      setComment("");
      showNotice(`${action.name} · ${state}`);
    },
    onSettled: () =>
      Promise.all([
        client.invalidateQueries({ queryKey: qk.work(scope, workID) }),
        client.invalidateQueries({ queryKey: qk.works(scope) }),
      ]),
  });
  const disabled = busy || offline || command.isPending || !plan;
  return (
    <>
      {plan && (
        <>
          <p className="note">
            {[
              plan.proposed_by,
              formatDateTime(plan.created_at, locale),
              plan.stage_id,
              plan.policy_verdict,
              plan.required_approvals ? t("approvals.required", { count: plan.required_approvals }) : "",
              plan.break_glass ? (zh ? "紧急授权" : "Break-glass") : "",
            ]
              .filter(Boolean)
              .join(" · ")}
          </p>
          {plan.reason && <p>{plan.reason}</p>}
          {plan.last_error && <p className="note note--danger">{plan.last_error}</p>}
          {plan.effect_evaluation && (
            <p>
              {zh ? "效果核验" : "Effect check"} · {plan.effect_evaluation.verdict}
            </p>
          )}
          {plan.approvals?.map((item, index) => (
            <p className="note" key={index}>
              {[item.decision, item.approver_id, item.comment].filter(Boolean).join(" · ")}
            </p>
          ))}
          <details className="work-plan">
            <summary>{zh ? "操作计划" : "Plan"}</summary>
            <pre>{JSON.stringify(plan.args ?? {}, null, 2)}</pre>
            <code>{hash}</code>
            {plan.expires_at && (
              <p>
                {t("action.expiresAt")} · {formatDateTime(plan.expires_at, locale)}
              </p>
            )}
          </details>
        </>
      )}
      {waiting && mismatched && (
        <p className="note note--warning" role="alert">
          {t("approvals.conflict")}
        </p>
      )}
      {waiting && expired && <p className="note note--warning">{t("action.expired")}</p>}
      {waiting && approver && hash && !mismatched && !expired && (
        <>
          <label className="field">
            <span>{t("approvals.reason")}</span>
            <input
              className="input"
              maxLength={500}
              value={comment}
              disabled={disabled}
              onChange={(e) => setComment(e.target.value)}
            />
          </label>
          <div className="works-detail__controls">
            <button
              type="button"
              className="btn btn-primary btn-sm"
              disabled={disabled}
              onClick={() => command.mutate("approve")}
            >
              {t("approvals.approve")}
            </button>
            <button
              type="button"
              className="btn btn-danger btn-sm"
              disabled={disabled}
              onClick={() => command.mutate("reject")}
            >
              {t("approvals.reject")}
            </button>
          </div>
        </>
      )}
      {unknown && (
        <>
          <p className="note note--warning">{t("action.unknownEffectHint")}</p>
          <div className="works-detail__controls">
            {operator && (
              <button
                type="button"
                className="btn btn-sm"
                disabled={disabled}
                onClick={() => command.mutate("inspect")}
              >
                {zh ? "重新核查" : "Inspect again"}
              </button>
            )}
            {approver && !finding && (
              <>
                <button
                  type="button"
                  className="btn btn-sm"
                  disabled={disabled}
                  onClick={() => setFinding("applied")}
                >
                  {zh ? "标记已生效" : "Mark applied"}
                </button>
                <button
                  type="button"
                  className="btn btn-sm"
                  disabled={disabled}
                  onClick={() => setFinding("not_applied")}
                >
                  {zh ? "标记未生效" : "Mark not applied"}
                </button>
              </>
            )}
          </div>
          {finding && approver && (
            <div className="works-confirm">
              <strong>
                {finding === "applied"
                  ? zh
                    ? "变更已生效"
                    : "The change was applied"
                  : zh
                    ? "变更未生效"
                    : "The change was not applied"}
              </strong>
              <label className="field">
                <span>{zh ? "核实了什么？" : "What did you check?"}</span>
                <textarea
                  className="textarea"
                  rows={2}
                  value={comment}
                  maxLength={1000}
                  disabled={disabled}
                  onChange={(e) => setComment(e.target.value)}
                />
              </label>
              <div className="works-detail__controls">
                <button
                  className="btn btn-sm btn-primary"
                  type="button"
                  disabled={disabled || !comment.trim()}
                  onClick={() => command.mutate(finding)}
                >
                  {zh ? "记录" : "Record"}
                </button>
                <button
                  className="btn btn-sm"
                  type="button"
                  disabled={disabled}
                  onClick={() => {
                    setFinding(null);
                    setComment("");
                  }}
                >
                  {t("common.cancel")}
                </button>
              </div>
            </div>
          )}
        </>
      )}
      {command.error && <ErrorMessage error={toDesktopError(command.error)} />}
    </>
  );
}
