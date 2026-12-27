import { useMutation, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";

import { toDesktopError } from "../../bridge/errors";
import { reviewMemory, reviseMemory, type LearnedMemory } from "../../bridge/memory";
import { Dialog } from "../../components/ui/Dialog";
import { ErrorMessage } from "../../components/ui/ErrorState";
import { useI18n } from "../../i18n/I18nProvider";
import { useUiStore } from "../../state/uiStore";
import { useConnection } from "../connect/ConnectionContext";
import { useMemoryLabels } from "./labels";
import { learnedKey } from "./useLearnedMemories";

export interface Review {
  memory: LearnedMemory;
  action: "approve" | "edit" | "reject" | "archive" | "restore";
}

export function ReviewDialog({ review, close }: { review: Review; close: () => void }) {
  const { t } = useI18n();
  const labels = useMemoryLabels();
  const { scope } = useConnection();
  const client = useQueryClient();
  const notice = useUiStore((state) => state.showNotice);
  const { memory, action } = review;
  const editing = action === "edit" || action === "restore";
  const revoke = action === "reject" || action === "archive";
  const [title, setTitle] = useState(memory.title);
  const [content, setContent] = useState(memory.content);
  const [evidence, setEvidence] = useState("");
  const [reason, setReason] = useState("");
  const changed = title.trim() !== memory.title.trim() || content.trim() !== memory.content.trim();
  const fresh = evidence.trim() !== "" && !memory.evidence_refs.includes(evidence.trim());
  const valid = !editing || (title.trim() && content.trim() && changed && (action !== "restore" || fresh));
  const mutation = useMutation({
    mutationKey: learnedKey(scope),
    mutationFn: async () => {
      if (action === "edit" || action === "restore") {
        const redactions = await reviseMemory(memory, title.trim(), content.trim(), evidence.trim());
        return redactions ? `${labels.revised} ${labels.redacted} · ${redactions}` : labels.revised;
      }
      await reviewMemory(memory, action, reason.trim());
      return { approve: labels.approved, reject: labels.rejected, archive: labels.archived }[action];
    },
    onSettled: async (message) => {
      await client.invalidateQueries({ queryKey: learnedKey(scope) });
      if (message) {
        notice(message);
        close();
      }
    },
  });
  const error = mutation.error && toDesktopError(mutation.error);
  const busy = mutation.isPending;
  const heading =
    action === "reject" ? labels.rejectTitle : action === "archive" ? labels.archiveTitle : labels[action];
  return (
    <Dialog title={heading} onClose={close} busy={busy}>
      <form
        className="memory-review"
        onSubmit={(event) => {
          event.preventDefault();
          if (valid && !busy && error?.kind !== "conflict") mutation.mutate();
        }}
      >
        <span className="note mono">
          {memory.scope} · {memory.scope_id} · {memory.id} · v{memory.version}
        </span>
        {editing ? (
          <>
            <p className="note">{action === "restore" ? labels.staleHint : labels.reviewHint}</p>
            <label className="field">
              <span className="field-label">{t("memory.key")}</span>
              <input
                className="input"
                maxLength={200}
                value={title}
                disabled={busy}
                onChange={(e) => setTitle(e.target.value)}
              />
            </label>
            <label className="field">
              <span className="field-label">{t("memory.value")}</span>
              <textarea
                className="textarea"
                rows={6}
                maxLength={32000}
                value={content}
                disabled={busy}
                onChange={(e) => setContent(e.target.value)}
              />
            </label>
            {action === "restore" && (
              <label className="field">
                <span className="field-label">{labels.evidence}</span>
                <input
                  className="input mono"
                  maxLength={1024}
                  placeholder="run:…"
                  value={evidence}
                  disabled={busy}
                  onChange={(e) => setEvidence(e.target.value)}
                />
              </label>
            )}
          </>
        ) : (
          <>
            <strong>{memory.title}</strong>
            <div className="memory-row__value">{memory.content}</div>
            {revoke && <p className="note">{labels.revoke}</p>}
            {action === "reject" && (
              <label className="field">
                <span className="field-label">{labels.reason}</span>
                <textarea
                  className="textarea"
                  rows={2}
                  maxLength={2000}
                  value={reason}
                  disabled={busy}
                  onChange={(e) => setReason(e.target.value)}
                />
              </label>
            )}
          </>
        )}
        {error && (
          <ErrorMessage
            error={
              error.kind === "conflict"
                ? { ...error, message: labels.changed }
                : /poison|instruction/i.test(error.message)
                  ? { ...error, message: labels.unsafe }
                  : error
            }
          />
        )}
        <div className="dialog-actions">
          <button type="button" className="btn btn-sm" disabled={busy} onClick={close}>
            {t("common.cancel")}
          </button>
          <button
            type="submit"
            className={revoke ? "btn btn-danger btn-sm" : "btn btn-primary btn-sm"}
            disabled={busy || !valid || error?.kind === "conflict"}
          >
            {busy ? t("common.submitting") : editing ? labels.resubmit : labels[action]}
          </button>
        </div>
      </form>
    </Dialog>
  );
}
