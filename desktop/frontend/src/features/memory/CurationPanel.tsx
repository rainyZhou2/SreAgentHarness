import { useMutation, useQueryClient } from "@tanstack/react-query";

import { toDesktopError } from "../../bridge/errors";
import { decideCuration, runCuration } from "../../bridge/memory";
import { ErrorMessage, ErrorState } from "../../components/ui/ErrorState";
import { StatePanel } from "../../components/ui/StatePanel";
import { useI18n } from "../../i18n/I18nProvider";
import { useUiStore } from "../../state/uiStore";
import { useConnection } from "../connect/ConnectionContext";
import { useMemoryLabels } from "./labels";
import { learnedKey, useCurationSuggestions } from "./useLearnedMemories";

type Check = { action: "check" } | { action: "apply" | "dismiss"; id: string };

export function CurationPanel({ canReview }: { canReview: boolean }) {
  const { t } = useI18n();
  const labels = useMemoryLabels();
  const { scope, whoami } = useConnection();
  const roles = whoami?.roles ?? [];
  const client = useQueryClient();
  const notice = useUiStore((state) => state.showNotice);
  const suggestions = useCurationSuggestions();
  const mutation = useMutation({
    mutationKey: learnedKey(scope),
    mutationFn: async (input: Check) => {
      if (input.action === "check") {
        const report = await runCuration();
        const skipped = report.skipped.length ? ` · ${labels.skipped} ${report.skipped.join(", ")}` : "";
        return `${labels.suggested} · ${report.new_proposals}${skipped}`;
      }
      await decideCuration(input.id, input.action);
      return input.action === "apply" ? labels.applied : labels.kept;
    },
    onSuccess: notice,
    onSettled: () => client.invalidateQueries({ queryKey: learnedKey(scope) }),
  });
  const error = mutation.error && toDesktopError(mutation.error);
  const busy = mutation.isPending;
  if (suggestions.isError)
    return (
      <ErrorState
        compact
        error={toDesktopError(suggestions.error)}
        onRetry={() => void suggestions.refetch()}
      />
    );
  if (suggestions.isPending) return <StatePanel tone="loading" title={t("common.loading")} compact />;
  if (suggestions.data === null) return <StatePanel tone="info" title={labels.noCuration} compact />;

  return (
    <>
      <div className="memory-head">
        <p className="note">{labels.curationHint}</p>
        {(roles.includes("operator") || roles.includes("admin")) && (
          <button
            type="button"
            className="btn btn-sm"
            disabled={busy}
            onClick={() => mutation.mutate({ action: "check" })}
          >
            {busy && mutation.variables.action === "check" ? t("common.submitting") : labels.check}
          </button>
        )}
      </div>
      {error && (
        <ErrorMessage error={error.kind === "conflict" ? { ...error, message: labels.changed } : error} />
      )}
      {suggestions.data.length === 0 && <StatePanel tone="empty" title={labels.noSuggestions} compact />}
      {suggestions.data.map((proposal) => {
        const signal = proposal.signal;
        const title =
          signal === "duplicate" ||
          signal === "refuted_by_history" ||
          signal === "superseded_fact" ||
          signal === "unused"
            ? labels[signal]
            : signal;
        return (
          <article className="memory-row" key={proposal.id}>
            <div className="memory-row__main">
              <strong>{title}</strong>
              <p className="note">{proposal.reason}</p>
              {proposal.targets.map((target) => (
                <div className="memory-row__value" key={target.memory_id}>
                  <strong>{target.title}</strong> · {target.scope_id || target.scope} · v{target.version}
                  <div>{target.content}</div>
                </div>
              ))}
              {proposal.keeper && (
                <div className="memory-related">
                  <strong>
                    {labels.keeping} · {proposal.keeper.title}
                  </strong>
                  <div className="memory-row__value">{proposal.keeper.content}</div>
                </div>
              )}
              {proposal.evidence.length > 0 && (
                <span className="mono note">{proposal.evidence.join(" · ")}</span>
              )}
            </div>
            {canReview && (
              <div className="memory-row__actions">
                {(["apply", "dismiss"] as const).map((action) => (
                  <button
                    type="button"
                    className={action === "apply" ? "btn btn-sm btn-primary" : "btn btn-sm"}
                    key={action}
                    disabled={busy}
                    onClick={() => mutation.mutate({ id: proposal.id, action })}
                  >
                    {labels[action]}
                  </button>
                ))}
              </div>
            )}
          </article>
        );
      })}
    </>
  );
}
