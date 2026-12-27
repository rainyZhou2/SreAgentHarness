import { useQueryClient } from "@tanstack/react-query";
import { useState } from "react";

import { toDesktopError } from "../../bridge/errors";
import type { LearnedMemory, LearnedStatus } from "../../bridge/memory";
import { ErrorState } from "../../components/ui/ErrorState";
import { Icon } from "../../components/ui/Icon";
import { StatePanel } from "../../components/ui/StatePanel";
import { useI18n } from "../../i18n/I18nProvider";
import { formatRelativeTime } from "../../lib/format";
import { useConnection } from "../connect/ConnectionContext";
import { CurationPanel } from "./CurationPanel";
import { useMemoryLabels } from "./labels";
import { ReviewDialog, type Review } from "./ReviewDialog";
import { learnedKey, useCurationSuggestions, useLearnedPage } from "./useLearnedMemories";

const sections = ["review", "curation", "APPROVED", "STALE"] as const;
type Section = (typeof sections)[number];

export function LearnedPanel() {
  const { t } = useI18n();
  const labels = useMemoryLabels();
  const { scope, whoami } = useConnection();
  const roles = whoami?.roles ?? [];
  const canReview = roles.includes("admin") || roles.includes("approver");
  const client = useQueryClient();
  const [section, setSection] = useState<Section>("review");
  const [input, setInput] = useState("");
  const [search, setSearch] = useState("");
  const [review, setReview] = useState<Review | null>(null);
  const suggestions = useCurationSuggestions();
  const approved = useLearnedPage("APPROVED");
  const statuses: LearnedStatus[] =
    section === "review" ? ["VERIFIED", "CANDIDATE"] : section === "curation" ? [] : [section];
  return (
    <div className="memory-panel" role="tabpanel" aria-label={labels.learned}>
      <div className="memory-sections">
        {sections.map((key) => (
          <button
            type="button"
            key={key}
            aria-pressed={section === key}
            className={section === key ? "btn btn-sm" : "btn btn-sm btn-ghost"}
            onClick={() => {
              setSection(key);
              setInput("");
              setSearch("");
            }}
          >
            {labels[key]}
            {key === "curation" && !!suggestions.data?.length && (
              <span className="mono">{suggestions.data.length}</span>
            )}
          </button>
        ))}
        <button
          type="button"
          className="btn btn-sm btn-ghost"
          aria-label={t("common.refresh")}
          title={t("common.refresh")}
          onClick={() => void client.invalidateQueries({ queryKey: learnedKey(scope) })}
        >
          <Icon name="refresh" size={15} />
        </button>
      </div>
      {!canReview && <p className="note">{labels.readOnly}</p>}
      {section === "curation" ? (
        <CurationPanel canReview={canReview} />
      ) : (
        <>
          {section === "review" && <p className="note">{labels.reviewHint}</p>}
          {section === "STALE" && <p className="note">{labels.staleHint}</p>}
          <form
            className="memory-search"
            role="search"
            onSubmit={(event) => {
              event.preventDefault();
              setSearch(input.trim());
            }}
          >
            <input
              type="search"
              className="input"
              maxLength={256}
              aria-label={labels.search}
              placeholder={labels.search}
              value={input}
              onChange={(event) => {
                setInput(event.target.value);
                if (!event.target.value) setSearch("");
              }}
            />
            <button type="submit" className="btn btn-sm">
              {labels.searchGo}
            </button>
          </form>
          {statuses.map((status) => (
            <MemoryGroup
              key={status + search}
              status={status}
              search={search}
              related={section === "review" ? approved.data?.memories : undefined}
              onReview={canReview ? setReview : undefined}
            />
          ))}
        </>
      )}
      {review && canReview && <ReviewDialog review={review} close={() => setReview(null)} />}
    </div>
  );
}

interface GroupProps {
  status: LearnedStatus;
  search: string;
  related?: LearnedMemory[];
  onReview?: (review: Review) => void;
}

function MemoryGroup({ status, search, related, onReview }: GroupProps) {
  const labels = useMemoryLabels();
  const { t } = useI18n();
  const [cursors, setCursors] = useState<string[]>([]);
  const page = useLearnedPage(status, search, cursors.at(-1));
  const next = page.data?.next_cursor;
  const previous = cursors.length > 0;
  return (
    <section className="memory-group" aria-label={labels[status]}>
      <h3>
        {labels[status]}
        {page.data && (
          <span className="chip mono">
            {page.data.memories.length}
            {next || page.data.at_limit ? "+" : ""}
          </span>
        )}
        {previous && (
          <button type="button" className="btn btn-sm" onClick={() => setCursors(cursors.slice(0, -1))}>
            {labels.previous}
          </button>
        )}
        {next && (
          <button type="button" className="btn btn-sm" onClick={() => setCursors([...cursors, next])}>
            {labels.next}
          </button>
        )}
      </h3>
      {page.isPending ? (
        <StatePanel compact tone="loading" title={t("common.loading")} />
      ) : page.isError ? (
        <ErrorState compact error={toDesktopError(page.error)} onRetry={() => void page.refetch()} />
      ) : (
        <>
          {page.data.at_limit && <p className="note">{labels.limit}</p>}
          {!page.data.memories.length && <p className="note">{labels.empty}</p>}
          {page.data.memories.map((memory) => (
            <MemoryCard
              key={memory.id}
              memory={memory}
              onReview={onReview}
              related={
                memory.subject
                  ? related?.find(
                      (old) =>
                        old.scope === memory.scope &&
                        old.scope_id === memory.scope_id &&
                        old.subject === memory.subject &&
                        old.id !== memory.id,
                    )
                  : undefined
              }
            />
          ))}
        </>
      )}
    </section>
  );
}

function MemoryCard({
  memory,
  related,
  onReview,
}: {
  memory: LearnedMemory;
  related?: LearnedMemory;
  onReview?: (review: Review) => void;
}) {
  const labels = useMemoryLabels();
  const { t, locale } = useI18n();
  const actions = {
    VERIFIED: ["approve", "edit", "reject"],
    CANDIDATE: ["edit", "reject"],
    APPROVED: ["archive"],
    STALE: ["restore", "archive"],
  } satisfies Record<LearnedStatus, Review["action"][]>;
  const refs = [...memory.source_refs, ...memory.evidence_refs];
  return (
    <article className="memory-row">
      <div className="memory-row__main">
        <strong>{memory.title || memory.subject || memory.id}</strong>
        <div className="mono note">
          {[
            memory.scope,
            memory.scope_id,
            memory.memory_type,
            "v" + memory.version,
            memory.trust && labels.trust + " " + memory.trust,
            memory.confidence != null && labels.confidence + " " + Math.round(memory.confidence * 100) + "%",
            formatRelativeTime(memory.updated_at || memory.created_at, locale),
          ]
            .filter(Boolean)
            .join(" · ")}
        </div>
        <div className="memory-row__value">{memory.content}</div>
        {refs.length > 0 && <span className="note mono">{refs.join(" · ")}</span>}
        {related && (
          <details className="memory-related" open>
            <summary>
              {labels.related} · {related.title}
            </summary>
            <div className="memory-row__value">{related.content}</div>
          </details>
        )}
      </div>
      {onReview && (
        <div className="memory-row__actions">
          {actions[memory.status].map((action) => (
            <button
              type="button"
              key={action}
              className={action === "approve" ? "btn btn-primary btn-sm" : "btn btn-sm"}
              onClick={() => onReview({ action, memory })}
            >
              {action === "edit" ? t("memory.edit") : labels[action]}
            </button>
          ))}
        </div>
      )}
    </article>
  );
}
