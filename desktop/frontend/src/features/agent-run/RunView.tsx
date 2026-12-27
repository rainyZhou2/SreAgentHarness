import { useQuery } from "@tanstack/react-query";
import { useState } from "react";

import { getAppBridge } from "../../bridge/bridge";
import { toDesktopError } from "../../bridge/errors";
import { hasRole, parseRunWorkflow } from "../../bridge/workflow";
import { ErrorState } from "../../components/ui/ErrorState";
import { SkeletonLines, StatePanel } from "../../components/ui/StatePanel";
import { useI18n } from "../../i18n/I18nProvider";
import { useProjectionQuery } from "../../hooks/useProjectionQuery";
import { qk } from "../../lib/queryKeys";
import { isTerminalRunStatus, runStatusKey } from "../../lib/status";
import { assessProjectionCompatibility } from "../../lib/version";
import { useStreamStore } from "../../state/streamStore";
import { BlockRenderer } from "../blocks/BlockRenderer";
import { useConnection } from "../connect/ConnectionContext";
import { RunControls } from "./RunControls";
import { RunWorkflowPanel } from "./RunWorkflow";
import "./RunView.css";

interface DecisionNotice {
  actionID: string;
  decision: "approve" | "reject";
}

export function RunView({
  runId,
  scope,
  offline,
  streamError,
  onReconnectStream,
}: {
  runId: string;
  scope: string;
  offline: boolean;
  streamError?: string | null;
  onReconnectStream?: () => void;
}) {
  const { t, locale } = useI18n();
  const { whoami } = useConnection();
  const query = useProjectionQuery(scope, runId);
  const stream = useStreamStore((state) => state.streams[runId]);
  const [notices, setNotices] = useState<DecisionNotice[]>([]);

  const projection = query.data;
  const [expanded, setExpanded] = useState(false);
  const status = projection?.status ?? "";
  const waiting = ["WAITING_INPUT", "WAITING_APPROVAL", "WAITING_CHILDREN", "FAILED", "NEEDS_HUMAN"].includes(status)
    || projection?.blocks.some((block) => block.kind === "action" && block.data.tool_name === "plan.review");
  const showDetails = waiting || expanded;
  const workflow = useQuery({
    queryKey: [...qk.runSteps(scope, runId), "workflow", projection?.runVersion],
    queryFn: async () => parseRunWorkflow(await getAppBridge().RunView(runId), runId),
    enabled: !!projection && showDetails && !offline && !query.isError,
    gcTime: 30_000,
    refetchInterval: ({ state }) => state.status === "success" && !isTerminalRunStatus(status) ? 5_000 : false,
  });
  if (query.isPending) {
    return (
      <div className="run-view" aria-busy="true">
        <StatePanel tone="loading" title={t("run.loading")} compact />
        <SkeletonLines rows={2} compact />
      </div>
    );
  }

  if (query.isError || !projection) {
    return (
      <div className="run-view">
        <ErrorState
          error={toDesktopError(query.error)}
          onRetry={() => void query.refetch()}
          compact
        />
      </div>
    );
  }

  const sortedBlocks = [...projection.blocks].sort((left, right) => left.ordinal - right.ordinal);
  const invalidBlocks = sortedBlocks.filter((block) => block.kind === "invalid").length;
  const compatibility = assessProjectionCompatibility(projection);
  const statusLabel = t(runStatusKey(projection.status));
  const streamText = stream?.text ?? "";
  const current = workflow.isSuccess && workflow.data.run.version === projection.runVersion;
  const canOperate = hasRole(whoami, "operator");

  return (
    <div className="run-view">
      <p className="visually-hidden" aria-live="polite">
        {statusLabel}
      </p>

      {compatibility.newerServer || compatibility.clientOutdated ? (
        <StatePanel
          tone="warning"
          title={t("run.incompatible")}
          body={compatibility.clientOutdated ? t("run.minimumClient") : undefined}
          compact
        />
      ) : null}

      {invalidBlocks > 0 ? (
        <StatePanel tone="warning" title={t("run.partial")} compact />
      ) : null}

      {streamError ? (
        <StatePanel
          tone="warning"
          title={t("run.streamError")}
          compact
          action={
            onReconnectStream ? (
              <button type="button" className="btn btn-sm" onClick={onReconnectStream}>
                {t("run.reconnect")}
              </button>
            ) : null
          }
        />
      ) : null}

      {!waiting && (
        <button type="button" className="btn btn-sm btn-ghost run-workflow__toggle" aria-expanded={expanded}
          onClick={() => setExpanded(!expanded)}>
          {locale === "zh" ? "计划、流程与执行轨迹" : "Plan, flow and trace"} · {runId.slice(-8)}
        </button>
      )}
      {showDetails && !offline && workflow.isPending && <StatePanel tone="loading" title={t("trace.loading")} compact />}
      {showDetails && workflow.error && (
        <ErrorState error={toDesktopError(workflow.error)} onRetry={() => void workflow.refetch()} compact />
      )}
      {showDetails && workflow.data && (
        <>
          {!current && <p className="note note--warning">{t("run.controlConflict")}</p>}
          <RunWorkflowPanel data={workflow.data} allowInput={!offline && current && status === "WAITING_INPUT"} />
        </>
      )}
      <div className="run-view__blocks">
        {sortedBlocks.length === 0 && !showDetails ? (
          <StatePanel tone="empty" title={t("run.empty")} compact />
        ) : (
          sortedBlocks.map((block) => {
            const isPlan = block.kind === "action" && block.data.tool_name === "plan.review";
            const reviewed = isPlan && current && workflow.data.plans.some((step) =>
              step.review && step.status === "WAITING_APPROVAL" && step.artifact?.flow?.nodes?.length &&
              step.artifact.plan_hash &&
              block.data.target === "plan:" + step.artifact.plan_hash.replace(/^sha256:/, ""));
            return (
              <BlockRenderer
                key={block.kind === "action" ? `${block.id}:${projection.runVersion}:${block.data.intent_hash}` : block.id}
                block={block.kind === "action" && isPlan && !reviewed ? { ...block, data: { ...block.data, controls: [] } } : block}
                runId={runId}
                runVersion={projection.runVersion}
                scope={scope}
                offline={offline}
                onActionRecorded={(actionID, decision) =>
                  setNotices((current) => [...current, { actionID, decision }])
                }
              />
            );
          })
        )}
      </div>

      {streamText !== "" ? (
        <div className="run-stream" aria-live="off">
          <span className="run-stream__label">{t("run.responding")}</span>
          <p className="run-stream__text">{streamText}</p>
        </div>
      ) : null}

      {notices.map((notice) => (
        <p
          key={`${notice.actionID}-${notice.decision}`}
          className="run-view__notice"
          role="status"
        >
          {notice.decision === "approve" ? t("action.recordedApprove") : t("action.recordedReject")}
          <span className="mono run-view__notice-id">{notice.actionID}</span>
        </p>
      ))}

      {canOperate && (
        <RunControls
          key={projection.runVersion}
          runId={runId}
          runVersion={projection.runVersion}
          status={projection.status}
          scope={scope}
          offline={offline}
        />
      )}
    </div>
  );
}
