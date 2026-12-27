import { useIsMutating, useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";

import { bridge } from "../../bridge/bridge";
import { toDesktopError, type DesktopError } from "../../bridge/errors";
import { preferences, savePreference } from "../../bridge/memory";
import type { PersonalMemory } from "../../bridge/types";
import { Dialog } from "../../components/ui/Dialog";
import { ErrorMessage, ErrorState } from "../../components/ui/ErrorState";
import { Icon } from "../../components/ui/Icon";
import { StatePanel } from "../../components/ui/StatePanel";
import { useI18n } from "../../i18n/I18nProvider";
import { formatRelativeTime } from "../../lib/format";
import { qk } from "../../lib/queryKeys";
import { useUiStore } from "../../state/uiStore";
import { useConnection } from "../connect/ConnectionContext";
import { LearnedPanel } from "./LearnedPanel";
import { useMemoryLabels } from "./labels";
import { learnedKey, usePendingMemoryCount } from "./useLearnedMemories";
import "./MemoryDialog.css";

function memoryKey(memory: PersonalMemory): string {
  return memory.subject?.replace(/^pref:/, "") || memory.title || "";
}

export function MemoryDialog() {
  const { scope } = useConnection();
  return <MemoryWorkspace key={scope} />;
}

function MemoryWorkspace() {
  const { t, locale } = useI18n();
  const labels = useMemoryLabels();
  const { scope, offline, whoami } = useConnection();
  const [learned, setLearned] = useState(false);
  const pending = usePendingMemoryCount(false);
  const disconnected = offline || !whoami;
  const close = useUiStore((state) => state.closeMemory);
  const showNotice = useUiStore((state) => state.showNotice);
  const queryClient = useQueryClient();
  const query = useQuery({
    queryKey: qk.memories(scope),
    queryFn: preferences,
    enabled: !disconnected,
    staleTime: 10_000,
  });
  const memories = query.data ?? [];
  const [formOpen, setFormOpen] = useState(false);
  const [editing, setEditing] = useState<string | null>(null);
  const [key, setKey] = useState("");
  const [value, setValue] = useState("");
  const [error, setError] = useState<DesktopError | null>(null);
  const [deleting, setDeleting] = useState<PersonalMemory | null>(null);

  function openAdd() {
    setEditing(null);
    setKey("");
    setValue("");
    setError(null);
    setFormOpen(true);
  }

  function openEdit(memory: PersonalMemory) {
    setEditing(memoryKey(memory));
    setKey(memory.title || memoryKey(memory));
    setValue(memory.content ?? "");
    setError(null);
    setFormOpen(true);
  }

  const save = useMutation({
    mutationFn: () => savePreference(key.trim(), value.trim()),
    onSuccess: (redactions) => {
      setFormOpen(false);
      setError(null);
      void queryClient.invalidateQueries({ queryKey: qk.memories(scope) });
      showNotice(redactions ? `${t("memory.saved")} ${labels.redacted} · ${redactions}` : t("memory.saved"));
      setKey("");
      setValue("");
    },
    onError: (cause) => {
      const error = toDesktopError(cause);
      setError(/poison|instruction/i.test(error.message) ? { ...error, message: labels.unsafe } : error);
    },
  });

  const remove = useMutation({
    mutationFn: (memory: PersonalMemory) => bridge.deleteMyMemory(memoryKey(memory)),
    onSuccess: () => {
      setDeleting(null);
      setError(null);
      void queryClient.invalidateQueries({ queryKey: qk.memories(scope) });
      showNotice(t("memory.deleted"));
    },
    onError: (cause) => setError(toDesktopError(cause)),
  });

  const learnedBusy = useIsMutating({ mutationKey: learnedKey(scope) });
  const busy = save.isPending || remove.isPending || learnedBusy > 0;
  return (
    <Dialog icon="book" title={t("memory.title")} onClose={close} busy={busy} wide className="dialog--memory">
      <div className="memory-tabs" role="tablist" aria-label={t("memory.title")}>
        <button
          type="button"
          role="tab"
          aria-selected={!learned}
          disabled={busy}
          onClick={() => setLearned(false)}
        >
          {labels.preferences}
        </button>
        <button
          type="button"
          role="tab"
          aria-selected={learned}
          disabled={busy}
          onClick={() => setLearned(true)}
        >
          {labels.learned}
          {pending > 0 && <span className="chip mono">{pending}</span>}
        </button>
      </div>
      {disconnected ? (
        <StatePanel tone="offline" title={t("permissions.offline")} compact />
      ) : learned ? (
        <LearnedPanel />
      ) : (
        <div className="memory-panel" role="tabpanel" aria-label={labels.preferences}>
          <div className="memory-head">
            <p className="note">{labels.private}</p>
            <span className="chip mono">{memories.length}</span>
            <button
              type="button"
              className="btn btn-primary btn-sm"
              onClick={openAdd}
              disabled={busy || formOpen}
            >
              <Icon name="plus" size={14} />
              {t("memory.add")}
            </button>
          </div>

          {formOpen ? (
            <form
              className="memory-form"
              onSubmit={(event) => {
                event.preventDefault();
                if (busy) return;
                if (key.trim() === "" || value.trim() === "") {
                  setError(toDesktopError(t("memory.required")));
                  return;
                }
                save.mutate();
              }}
            >
              <div className="memory-form__grid">
                <label className="field">
                  <span className="field-label">{t("memory.key")}</span>
                  <input
                    className="input mono"
                    value={key}
                    onChange={(event) => setKey(event.target.value)}
                    disabled={editing !== null || save.isPending}
                    placeholder="timezone / cluster / language"
                    maxLength={64}
                  />
                </label>
                <label className="field">
                  <span className="field-label">{t("memory.value")}</span>
                  <textarea
                    className="textarea"
                    rows={3}
                    value={value}
                    onChange={(event) => setValue(event.target.value)}
                    disabled={save.isPending}
                    maxLength={2000}
                  />
                </label>
              </div>
              {error ? <ErrorMessage error={error} /> : null}
              <div className="memory-form__actions">
                <button
                  type="button"
                  className="btn btn-sm"
                  onClick={() => setFormOpen(false)}
                  disabled={busy}
                >
                  {t("common.cancel")}
                </button>
                <button type="submit" className="btn btn-primary btn-sm" disabled={save.isPending}>
                  {save.isPending ? t("common.submitting") : t("common.save")}
                </button>
              </div>
            </form>
          ) : null}

          {query.isPending ? (
            <StatePanel tone="loading" title={t("common.loading")} compact />
          ) : query.isError ? (
            <ErrorState compact error={toDesktopError(query.error)} onRetry={() => void query.refetch()} />
          ) : memories.length === 0 ? (
            <div className="memory-empty">
              <StatePanel tone="empty" icon="book" title={t("memory.empty")} />
            </div>
          ) : (
            <div className="memory-list">
              {memories.map((memory) => (
                <div className="memory-row" key={memoryKey(memory)}>
                  <div className="memory-row__main">
                    <span className="memory-row__key mono">{memory.title || memoryKey(memory)}</span>
                    <span className="memory-row__value">{memory.content}</span>
                    {memory.updated_at && (
                      <span className="note">{formatRelativeTime(memory.updated_at, locale)}</span>
                    )}
                  </div>
                  <div className="memory-row__actions">
                    <button
                      type="button"
                      className="btn btn-ghost btn-sm"
                      disabled={busy || formOpen}
                      onClick={() => openEdit(memory)}
                    >
                      <Icon name="pencil" size={13} />
                      {t("memory.edit")}
                    </button>
                    <button
                      type="button"
                      className="btn btn-ghost btn-sm"
                      disabled={busy || formOpen}
                      onClick={() => {
                        setError(null);
                        setDeleting(memory);
                      }}
                    >
                      <Icon name="trash" size={13} />
                      {t("memory.delete")}
                    </button>
                  </div>
                </div>
              ))}
            </div>
          )}

          {deleting ? (
            <Dialog title={t("memory.deleteTitle")} busy={busy} onClose={() => setDeleting(null)}>
              <strong>{deleting.title || memoryKey(deleting)}</strong>
              <p className="note">{t("memory.deleteBody")}</p>
              {error ? <ErrorMessage error={error} /> : null}
              <div className="dialog-actions">
                <button
                  type="button"
                  className="btn btn-sm"
                  disabled={busy}
                  onClick={() => setDeleting(null)}
                >
                  {t("common.cancel")}
                </button>
                <button
                  type="button"
                  className="btn btn-danger btn-sm"
                  onClick={() => remove.mutate(deleting)}
                  disabled={remove.isPending}
                >
                  {remove.isPending ? t("common.submitting") : t("memory.delete")}
                </button>
              </div>
            </Dialog>
          ) : null}
        </div>
      )}
    </Dialog>
  );
}
