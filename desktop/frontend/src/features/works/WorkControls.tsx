import { useMutation, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";

import { getAppBridge } from "../../bridge/bridge";
import { toDesktopError } from "../../bridge/errors";
import type { WorkViewData } from "../../bridge/types";
import { hasRole, postmortemID } from "../../bridge/workflow";
import { ErrorMessage } from "../../components/ui/ErrorState";
import { SafeMarkdown } from "../../components/ui/SafeMarkdown";
import { useI18n } from "../../i18n/I18nProvider";
import { qk } from "../../lib/queryKeys";
import { useConnection } from "../connect/ConnectionContext";

export interface WorkCommand {
  type: string;
  payload?: Record<string, unknown>;
  reason?: string;
}

export function isClosed(status: string) {
  return ["SUCCEEDED", "FAILED", "CANCELLED"].includes(status);
}

export function WorkControls({
  detail,
  busy,
  submit,
  openWork,
}: {
  detail: WorkViewData;
  busy: boolean;
  submit: (request: WorkCommand) => void;
  openWork: (id: string) => void;
}) {
  const { locale, t } = useI18n();
  const zh = locale === "zh";
  const { whoami, offline, scope } = useConnection();
  const client = useQueryClient();
  const { work, controls, history, stages } = detail;
  const closed = isClosed(work.status);
  const operator = hasRole(whoami, "operator");
  const approver = hasRole(whoami, "approver");
  const current = stages?.find((stage) => stage.status === "current") ?? stages?.[work.stage ?? 0];
  const prompt = history?.meta?.template?.stages?.find((s) => s.id === current?.id)?.confirm?.prompt;
  const critical = work.queue === "critical-mitigation";
  const canConfirm =
    work.status === "WAITING" && approver && (current?.type === "verify" || current?.type === "confirm");
  const [reason, setReason] = useState("");
  const [pending, setPending] = useState<string | null>(null);
  const report = useMutation({
    mutationFn: async () => {
      const markdown = await getAppBridge().WorkPostmortem(work.id);
      if (typeof markdown !== "string" || !markdown.trim()) throw new Error(t("works.error"));
      return markdown;
    },
  });
  const create = useMutation({
    mutationFn: async () => postmortemID(await getAppBridge().CreatePostmortem(work.id)),
    onSuccess: () => {
      void client.invalidateQueries({ queryKey: qk.works(scope) });
    },
  });
  const disabled = busy || offline || report.isPending || create.isPending;
  const labels: Record<string, string> = {
    pause: t("works.pause"),
    resume: t("works.resume"),
    wake: t("works.wake"),
    reopen: t("works.reopen"),
    cancel: zh ? "取消任务" : "Cancel Work",
    resolve: zh ? "解除阻塞" : "Resolve blocker",
    replan: zh ? "重新规划" : "Replan",
    satisfied: zh ? "确认达标" : "Confirm outcome",
    not_satisfied: zh ? "未达标" : "Not satisfied",
    set_queue: critical
      ? zh
        ? "返回调查队列"
        : "Return to investigation"
      : zh
        ? "升级至紧急缓解"
        : "Escalate to mitigation",
  };
  const commands = new Set(
    (controls ?? []).filter(
      (type) =>
        ["pause", "resume", "wake", "replan", "resolve", "cancel"].includes(type) ||
        (type === "reopen" && approver),
    ),
  );
  // The lifecycle projection lists scheduling controls only. Confirmation and queue changes
  // are separate Work commands, constrained by the current stage and version.
  if (canConfirm) {
    commands.add("satisfied");
    commands.add("not_satisfied");
  }
  if (!closed && controls?.length) commands.add("set_queue");
  const canCommand =
    operator && Number.isSafeInteger(work.version) && (work.version ?? 0) > 0 && commands.size > 0;
  if (!canCommand && !closed) return null;

  function confirm(type: string) {
    const comment = reason.trim();
    if (type === "satisfied" || type === "not_satisfied") {
      submit({ type: "confirm", payload: { verdict: type, comment } });
    } else if (type === "set_queue") {
      submit({
        type,
        payload: { queue: critical ? "incident-investigate" : "critical-mitigation" },
        reason: comment,
      });
    } else {
      submit({ type, reason: comment, payload: type === "resolve" ? { comment } : {} });
    }
    setPending(null);
    setReason("");
  }

  return (
    <section>
      <h4>{t("works.controls")}</h4>
      <div className="works-detail__controls">
        {canCommand &&
          Array.from(commands, (type) => (
            <button
              key={type}
              type="button"
              className={type === "cancel" ? "btn btn-sm btn-danger" : "btn btn-sm"}
              disabled={disabled || pending !== null}
              onClick={() =>
                ["pause", "resume", "wake"].includes(type) ? submit({ type }) : setPending(type)
              }
            >
              {labels[type]}
            </button>
          ))}
        {closed && (
          <>
            <button className="btn btn-sm" type="button" disabled={disabled} onClick={() => report.mutate()}>
              {zh ? "复盘报告" : "Postmortem"}
            </button>
            {operator && !["postmortem", "follow-up"].includes(history?.meta?.template?.id ?? "") && (
              <button
                className="btn btn-sm"
                type="button"
                disabled={disabled}
                onClick={() => create.mutate(undefined, { onSuccess: openWork })}
              >
                {zh ? "打开复盘任务" : "Open postmortem Work"}
              </button>
            )}
          </>
        )}
      </div>
      {canCommand && pending && commands.has(pending) && (
        <div className="works-confirm">
          <strong>{labels[pending]}</strong>
          {pending === "cancel" && (
            <p className="note note--warning">
              {zh
                ? "将停止后续调查。已发出的变更不会撤销。"
                : "Stops further investigations. Changes already dispatched remain in effect."}
            </p>
          )}
          {pending === "set_queue" && (
            <p className="note">
              {zh
                ? "调整调度优先级，审批和风险规则保持不变。"
                : "Changes scheduling priority. Approval and risk rules still apply."}
            </p>
          )}
          {["satisfied", "not_satisfied"].includes(pending) && prompt && <p>{prompt}</p>}
          <label className="field">
            <span>
              {pending === "satisfied"
                ? zh
                  ? "核实了什么？"
                  : "What did you check?"
                : pending === "not_satisfied"
                  ? zh
                    ? "仍有哪些问题？"
                    : "What is still wrong?"
                  : pending === "resolve"
                    ? zh
                      ? "修复了什么？"
                      : "What did you fix?"
                    : t("action.reason")}
            </span>
            <textarea
              className="textarea"
              rows={2}
              maxLength={500}
              value={reason}
              onChange={(e) => setReason(e.target.value)}
            />
          </label>
          <div className="works-detail__controls">
            <button
              type="button"
              className={pending === "cancel" ? "btn btn-sm btn-danger" : "btn btn-sm btn-primary"}
              disabled={disabled}
              onClick={() => confirm(pending)}
            >
              {zh ? "确认" : "Confirm"}
            </button>
            <button
              type="button"
              className="btn btn-sm"
              onClick={() => {
                setPending(null);
                setReason("");
              }}
            >
              {t("common.cancel")}
            </button>
          </div>
        </div>
      )}
      {(create.error || report.error) && (
        <ErrorMessage error={toDesktopError(create.error || report.error)} />
      )}
      {report.data && <SafeMarkdown text={report.data} />}
    </section>
  );
}
