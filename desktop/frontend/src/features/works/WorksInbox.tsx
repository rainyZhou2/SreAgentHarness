import { useMutation, useQueryClient } from "@tanstack/react-query";
import { lazy, Suspense, useEffect, useRef, useState } from "react";

import { bridge } from "../../bridge/bridge";
import { toDesktopError, type DesktopError } from "../../bridge/errors";
import type { ActionApprovalCard, WorkAction, WorkSummary, WorkViewData } from "../../bridge/types";
import { Dialog } from "../../components/ui/Dialog";
import { ErrorMessage } from "../../components/ui/ErrorState";
import { StatePanel } from "../../components/ui/StatePanel";
import { StatusBadge } from "../../components/ui/StatusBadge";
import { useWorkViewQuery, useWorksQuery, type WorksFilter } from "../../hooks/useWorksQuery";
import { useI18n } from "../../i18n/I18nProvider";
import { formatDateTime, formatRelativeTime } from "../../lib/format";
import { qk } from "../../lib/queryKeys";
import { workStatusKey, workStatusTone } from "../../lib/status";
import { useUiStore } from "../../state/uiStore";
import { useConnection } from "../connect/ConnectionContext";
import type { AssignmentRequest } from "./HandoffPanel";
import { isClosed, WorkControls, type WorkCommand } from "./WorkControls";
import { WorkHistoryPanel } from "./WorkHistoryPanel";
import { WorkInspection } from "./WorkInspection";
import { WorkActionControls } from "./WorkActionControls";
import "./WorksInbox.css";

const DutyPanel = lazy(async () => ({ default: (await import("./DutyPanel")).DutyPanel }));
const ReliabilityPanel = lazy(() => import("./ReliabilityPanel"));
const HandoffPanel = lazy(async () => ({ default: (await import("./HandoffPanel")).HandoffPanel }));

const FILTERS: WorksFilter[] = ["active", "closed", "all"];

function goalText(work: WorkSummary): string {
  const description = work.goal?.description?.trim();
  if (description) {
    return description;
  }
  return work.goal?.intent ?? "";
}

function riskToneClass(risk?: string): string {
  const normalized = (risk ?? "").toUpperCase();
  if (normalized === "R2" || normalized === "R3") {
    return "chip--danger";
  }
  if (normalized === "R1") {
    return "chip--warning";
  }
  return "";
}

export function WorksInbox() {
  const { t, locale } = useI18n();
  const { scope, offline } = useConnection();
  const closeWorks = useUiStore((state) => state.closeWorks);
  const showNotice = useUiStore((state) => state.showNotice);
  const queryClient = useQueryClient();
  const [reviewOpen, setReviewOpen] = useState(false);
  const [filter, setFilter] = useState<WorksFilter>("active");
  const [selected, setSelected] = useState<string | null>(null);
  const [commandError, setCommandError] = useState<DesktopError | null>(null);
  const query = useWorksQuery(scope, !offline, filter);
  const works = query.data?.items ?? [];
  const view = useWorkViewQuery(scope, selected, offline);

  const detailPane = useRef<HTMLElement>(null);
  useEffect(() => {
    if (detailPane.current) detailPane.current.scrollTop = 0;
  }, [selected]);

  function jump(section: string) {
    const target = detailPane.current?.querySelector<HTMLElement>(`[data-work-section="${section}"]`);
    target?.focus({ preventScroll: true });
    target?.scrollIntoView?.({ block: "start" });
  }

  const firstID = works[0]?.id;
  useEffect(() => {
    if (!selected && firstID) setSelected(firstID);
  }, [firstID, selected]);

  const command = useMutation({
    mutationFn: (request: WorkCommand | AssignmentRequest) => {
      if ("assignment" in request) {
        return bridge.workCommand(request.id, request.type, request.version, { assignment: request.assignment });
      }
      const work = view.data?.work;
      if (!work?.version || work.version < 1 || !Number.isSafeInteger(work.version) || work.id !== selected || offline) throw new Error(t("works.commandFailed"));
      return bridge.workCommand(work.id, request.type, work.version, request.payload, request.reason);
    },
    onSuccess: (result) => {
      if (result.status !== "APPLIED" && result.status !== "PENDING") {
        setCommandError(toDesktopError(new Error(t("works.commandFailed"))));
        return;
      }
      setCommandError(null);
      showNotice(t("works.commandAccepted"));
    },
    onSettled: () => {
      void queryClient.invalidateQueries({ queryKey: qk.works(scope) });
      if (selected !== null) return queryClient.invalidateQueries({ queryKey: qk.work(scope, selected) });
    },
    onError: (cause) => {
      const normalized = toDesktopError(cause);
      setCommandError(normalized);
      showNotice(`${t("works.commandFailed")}: ${normalized.message}`);
    },
  });

  const detail: WorkViewData | undefined = view.data;
  const work = detail?.work;
  const actions = detail?.actions ?? [];
  const approvalCards = detail?.approval_cards ?? {};
  const invalidated = (detail?.invalidated_recommendations ?? []).filter(
    (inv) =>
      actions.some(
        (act) => act.name === inv.action && (inv.target === "" || act.target === inv.target),
      ) || (work?.goal?.subject_refs ?? []).includes(inv.target),
  );

  const busy = offline || view.isFetching || command.isPending || view.isError;

  return (
    <Dialog icon="pulse" title={t("works.title")} onClose={closeWorks} wide className="dialog--works">
      <div className="works-inbox">
        <aside className="works-list" aria-label={t("works.title")}>
          <div className="works-list__head">
            <span className="works-list__head-label">{t("work.title")}</span>
            <span className="chip mono">{works.length}</span>
          </div>

          <div className="works-list__filters" role="tablist">
            {FILTERS.map((value) => (
              <button
                key={value}
                type="button"
                role="tab"
                aria-selected={filter === value}
                disabled={command.isPending}
                className="works-list__filter"
                onClick={() => { setFilter(value); setSelected(null); setCommandError(null); }}
              >
                {value === "active"
                  ? t("works.filterActive")
                  : value === "closed"
                    ? t("works.filterClosed")
                    : t("works.filterAll")}
              </button>
            ))}
          </div>

          {offline && <p className="note note--warning">{t("connection.offline")}</p>}
          {query.isPending && !offline ? (
            <StatePanel tone="loading" title={t("works.loading")} compact />
          ) : null}
          {query.isError ? (
            <div className="works-alert" role="alert">
              <p className="note note--danger">{t("works.error")}</p>
              <ErrorMessage error={toDesktopError(query.error)} />
              <button type="button" className="btn btn-sm" onClick={() => void query.refetch()}>
                {t("common.retry")}
              </button>
            </div>
          ) : null}
          {query.data?.skipped ? (
            <p className="note note--warning">{t("works.partial")}</p>
          ) : null}

          {works.length > 0 ? (
            <ul className="works-list__items">
              {works.map((item) => (
                <li key={item.id}>
                  <button
                    type="button"
                    className="works-list__item"
                    data-active={selected === item.id}
                    disabled={command.isPending}
                    aria-current={selected === item.id ? "true" : undefined}
                    onClick={() => {
                      setSelected(item.id);
                      setCommandError(null);
                    }}
                  >
                    <span className="works-list__title">{item.title || item.id}</span>
                    <span className="works-list__meta">
                      <StatusBadge
                        tone={workStatusTone(item.status)}
                        label={t(workStatusKey(item.status))}
                      />
                      <span className="works-list__kind">{item.kind}</span>
                      {item.queue && <span>{item.queue}</span>}
                      {item.stage !== undefined && item.template?.stages?.[item.stage] && (
                        <span>{item.stage + 1}/{item.template.stages.length} · {item.template.stages[item.stage].id}</span>
                      )}
                      <span>{formatRelativeTime(item.updated_at, locale)}</span>
                    </span>
                    {item.goal?.subject_refs?.length ? (
                      <span className="works-list__title note">{item.goal.subject_refs.slice(0, 3).join(", ")}</span>
                    ) : null}
                    {item.reason ? <span className="works-list__reason">{item.reason}</span> : null}
                  </button>
                </li>
              ))}
            </ul>
          ) : null}
        </aside>

        <section ref={detailPane} className="works-detail" aria-label={t("works.title")}>
          <details className="works-handoff works-review" onToggle={(e) => setReviewOpen(e.currentTarget.open)}>
            <summary>{t("review.title")}</summary>
            {reviewOpen && <Suspense fallback={<p>{t("common.loading")}</p>}>
              <ReliabilityPanel key={scope} initial={work?.goal?.subject_refs?.find((ref) => ref.startsWith("service://")) ?? ""} />
            </Suspense>}
          </details>
          {detail === undefined && selected !== null && view.isPending && !offline ? (
            <StatePanel tone="loading" title={t("works.loading")} compact />
          ) : null}
          {view.isError ? (
            <div className="works-alert" role="alert">
              <p className="note note--danger">{t("works.error")}</p>
              <ErrorMessage error={toDesktopError(view.error)} />
              <button type="button" className="btn btn-sm" onClick={() => void view.refetch()}>
                {t("common.retry")}
              </button>
            </div>
          ) : null}
          {query.isSuccess && !selected && !works.length && !query.data.skipped && (
            <StatePanel
              tone="empty"
              icon="layers"
              title={t("works.empty")}
              body={t("works.select")}
            />
          )}
          {work && (
            <>
              <header className="works-detail__head">
                <div>
                  <h3>{work.title || work.id}</h3>
                  <p className="note mono">{work.id}</p>
                </div>
                <StatusBadge tone={workStatusTone(work.status)} label={t(workStatusKey(work.status))} />
              </header>

              <div className="works-detail__meta">
                <span>{work.kind}</span>
                <span>
                  {t("works.updated")}: {formatRelativeTime(work.updated_at, locale)}
                </span>
                <span>
                  {t("works.runs")}: {work.runs_started ?? 0}
                </span>
                {work.queue && <span>{work.queue}</span>}
                {work.generation !== undefined && <span>{locale === "zh" ? "代次" : "Generation"} {work.generation}</span>}
                {work.created_at && <span>{locale === "zh" ? "创建于" : "Opened"} {formatDateTime(work.created_at, locale)}</span>}
                {detail?.history?.meta?.closed_at && <span>{locale === "zh" ? "关闭于" : "Closed"} {formatDateTime(detail.history.meta.closed_at, locale)}</span>}
                {work.version !== undefined ? <span className="mono">v{work.version}</span> : null}
              </div>

              {detail?.errors || detail?.history?.partial ? (
                <p role="status" className="note note--warning">{t("common.partialData")}</p>
              ) : null}
              {detail?.incident && !view.isError && (
                <nav className="works-jump" aria-label={t("works.sections")}>
                  <button type="button" onClick={() => jump("handoff")}>{t("works.overview")}</button>
                  {!!detail.incident.rca.candidates?.length && (
                    <button type="button" onClick={() => jump("evidence")}>{t("works.evidence")}</button>
                  )}
                  <button type="button" onClick={() => jump("actions")}>{t("works.actions")}</button>
                  {detail.attribution && <button type="button" onClick={() => jump("attribution")}>{t("works.contributions")}</button>}
                  <button type="button" onClick={() => jump("timeline")}>{t("timeline.title")}</button>
                </nav>
              )}
              {work.reason && <p className="note">{work.reason}</p>}
              {detail && !detail.incident && (
                <button type="button" className="btn btn-sm works-refresh" disabled={busy} onClick={() => void view.refetch()}>
                  {t("common.refresh")}
                </button>
              )}
              {detail?.incident && !view.isError ? (
                <Suspense fallback={<span>{t("common.loading")}</span>}>
                  <HandoffPanel
                    key={`${work.id}:${work.generation}`}
                    incident={detail.incident}
                    changeEffect={detail.attribution?.change_effect}
                    refreshing={busy || detail.work.id !== selected}
                    assign={(request) => command.mutate(request)}
                    onRefresh={() => void view.refetch()}
                  />
                </Suspense>
              ) : null}

              {detail?.incident?.duty && !view.isError && detail.work.id === selected ? (
                <Suspense fallback={<span>{t("common.loading")}</span>}>
                  <DutyPanel
                    key={`${work.id}-${work.generation}-${work.version}`}
                    duty={detail.incident.duty}
                    times={detail.incident.symptom_seconds}
                    busy={!work.version || busy}
                    readOnly={!work.version || isClosed(work.status)}
                    submit={(incident) => command.mutate({ type: "incident", payload: { incident } })}
                  />
                </Suspense>
              ) : null}

              {goalText(work) !== "" || work.goal?.subject_refs?.length ? (
                <section>
                  <h4>{t("works.goal")}</h4>
                  {goalText(work) && <p>{goalText(work)}</p>}
                  {work.goal?.subject_refs?.length ? (
                    <p className="works-detail__subjects">
                      <span className="works-detail__subjects-label">{t("works.subjects")}:</span>
                      {work.goal.subject_refs.map((ref) => (
                        <span key={ref} className="chip mono">
                          {ref}
                        </span>
                      ))}
                    </p>
                  ) : null}
                </section>
              ) : null}

              {detail?.waiting_on ? (
                <p className="works-detail__waiting">
                  {t("work.waitingOn")}: {detail.waiting_on}
                </p>
              ) : null}

              {detail?.stages?.length ? (
                <section>
                  <h4>{t("works.stages")}</h4>
                  <ol className="works-stages">
                    {detail.stages.map((stage) => (
                      <li key={stage.id} data-status={stage.status}>
                        <span className="works-stages__dot" aria-hidden="true" />
                        <span className="works-stages__id">{stage.id}</span>
                        {stage.phase ? <span className="chip">{stage.phase}</span> : null}
                      </li>
                    ))}
                  </ol>
                </section>
              ) : null}

              {detail && !view.isError && (
                <WorkControls key={`${work.id}:${work.version}`} detail={detail} busy={busy}
                  submit={command.mutate}
                  openWork={(id) => { setFilter("all"); setSelected(id); setCommandError(null); }} />
              )}

              {commandError ? <ErrorMessage error={commandError} /> : null}

              {invalidated.length > 0 ? (
                <section className="works-invalidated" role="status">
                  <h4>{t("works.invalidatedWarning")}</h4>
                  <ul className="works-invalidated__list">
                    {invalidated.map((inv) => (
                      <li key={`${inv.template}:${inv.action}:${inv.target}`}>
                        <span className="mono">{inv.action}</span> →{" "}
                        <span className="mono">{inv.target}</span>
                        {inv.reasons?.length ? (
                          <span className="note"> ({inv.reasons.join(", ")})</span>
                        ) : null}
                      </li>
                    ))}
                  </ul>
                </section>
              ) : null}

              <section data-work-section="actions" tabIndex={-1}>
                <h4>{t("works.actions")}</h4>
                {actions.length === 0 ? (
                  <p className="note">{t(detail?.errors?.actions ? "common.notAvailable" : "works.noActions")}</p>
                ) : (
                  <ul className="works-actions">
                    {actions.map((action: WorkAction) => {
                      const card: ActionApprovalCard | undefined = approvalCards[action.id];
                      const prov = card?.preview?.provenance;
                      return (
                        <li key={action.id} className="works-actions__card">
                          <div className="works-actions__row">
                            <span className="works-actions__name mono">{action.name}</span>
                            <span className="works-actions__target mono">{action.target}</span>
                            <span className={`chip ${riskToneClass(action.risk)}`}>
                              {action.risk}
                            </span>
                            <span className="chip">{action.state}</span>
                            {prov ? (
                              <span
                                className={`chip ${prov === "server_dry_run" ? "chip--positive" : "chip--warning"}`}
                              >
                                {prov === "server_dry_run"
                                  ? t("works.provenance.server_dry_run")
                                  : t("works.provenance.local_computed")}
                              </span>
                            ) : null}
                            {action.may_have_dispatched ? (
                              <span className="chip chip--warning">
                                {t("action.mayHaveDispatched")}
                              </span>
                            ) : null}
                          </div>

                          {card ? (
                            <div className="works-approval-card">
                              <div className="works-approval-card__meta">
                                {card.target_version ? (
                                  <span>
                                    {t("works.targetVersion")}:{" "}
                                    <code className="mono">{card.target_version}</code>
                                  </span>
                                ) : null}
                                {card.verification_window ? (
                                  <span>
                                    {t("works.verifyWindow")}: {card.verification_window}
                                  </span>
                                ) : null}
                                {card.stable_for ? (
                                  <span>
                                    {t("works.stableFor")}: {card.stable_for}
                                  </span>
                                ) : null}
                              </div>
                              {card.preview?.diffs?.length ? (
                                <ul className="works-approval-card__diffs">
                                  {card.preview.diffs.map((diff) => (
                                    <li key={diff.field} className="works-diff-row mono">
                                      <span className="works-diff-row__field">{diff.field}</span>
                                      <span className="works-diff-row__change">
                                        <span className="works-diff-val works-diff-val--before">
                                          {diff.before || "∅"}
                                        </span>
                                        <span className="works-diff-arrow" aria-hidden="true">
                                          →
                                        </span>
                                        <strong className="works-diff-val works-diff-val--after">
                                          {diff.after}
                                        </strong>
                                      </span>
                                    </li>
                                  ))}
                                </ul>
                              ) : null}
                              {card.preview?.estimated_impact ? (
                                <p className="note">
                                  {t("works.impact")}: {card.preview.estimated_impact}
                                </p>
                              ) : null}
                              {card.preview?.rollback_prerequisite ? (
                                <p className="note">
                                  {t("works.rollbackPrereq")}:{" "}
                                  {card.preview.rollback_prerequisite}
                                </p>
                              ) : null}
                            </div>
                          ) : null}

                          <WorkActionControls key={`${action.id}:${action.state}:${action.intent_hash}`}
                            workID={work.id} generation={work.generation} action={action} card={card} plan={detail?.history?.plans[action.id]}
                            busy={busy || !!detail?.errors?.actions} />
                        </li>
                      );
                    })}
                  </ul>
                )}
              </section>

              {detail?.attribution ? (
                <section data-work-section="attribution" tabIndex={-1}>
                  <h4>{t("works.attribution")}</h4>
                  <div className="works-attribution-grid">
                    <div className="works-attribution-cell">
                      <span className="works-attribution-cell__label">
                        {t("works.attr.applied")}
                      </span>
                      <strong className="mono">{detail.attribution.change_effect}</strong>
                    </div>
                    <div className="works-attribution-cell">
                      <span className="works-attribution-cell__label">
                        {t("works.attr.recovered")}
                      </span>
                      <strong className="mono">{detail.attribution.user_recovery}</strong>
                    </div>
                    <div className="works-attribution-cell">
                      <span className="works-attribution-cell__label">{t("works.attr.rca")}</span>
                      <strong className="mono">{detail.attribution.root_cause}</strong>
                    </div>
                  </div>
                  {detail.attribution.actions?.map((item) => (
                    <div className="works-contribution" key={item.action_id}>
                      <code>{item.action_id}</code>
                      <span>{[item.action_name, item.target].filter(Boolean).join(" → ")}</span>
                      <div>
                        {t("works.attr.applied")} · <b>{item.change_effect || t("common.unknown")}</b>
                        {" · "}{t("works.attr.contribution")} · <b>{item.contribution}</b>
                      </div>
                      {item.reasons?.map((reason, index) => <p className="note" key={index}>{reason}</p>)}
                    </div>
                  ))}
                </section>
              ) : null}

              {detail?.outcome ? (
                <section>
                  <h4>{t("works.outcome")}</h4>
                  <p className="works-outcome__verdict mono">
                    {detail.outcome.verdict ?? t("common.unknown")}
                  </p>
                  {detail.outcome.reasons?.length ? (
                    <ul className="works-outcome__reasons">
                      {detail.outcome.reasons.map((reason) => (
                        <li key={reason}>{reason}</li>
                      ))}
                    </ul>
                  ) : null}
                </section>
              ) : null}

              {detail?.history && !view.isError && detail.work.id === selected && work.generation && (
                <WorkInspection key={`${scope}:${work.id}:${work.generation}`} workID={work.id}
                  generation={work.generation} events={detail.history.events} />
              )}
              {detail?.history && <WorkHistoryPanel key={`${work.id}:${work.generation}`} history={detail.history} work={work}
                eventsUnavailable={!!detail.errors?.events} />}
            </>
          )}
        </section>
      </div>
    </Dialog>
  );
}
