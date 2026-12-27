import { useMutation, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";

import { getAppBridge } from "../../bridge/bridge";
import { toDesktopError } from "../../bridge/errors";
import { type RunWorkflow, commandStatus, hasRole } from "../../bridge/workflow";
import { ErrorMessage } from "../../components/ui/ErrorState";
import { useI18n } from "../../i18n/I18nProvider";
import { qk } from "../../lib/queryKeys";
import { useConnection } from "../connect/ConnectionContext";
import { TraceStep } from "../trace/TraceView";

function StepInput({ run, disabled }: { run: RunWorkflow["run"]; disabled: boolean }) {
  const { t, locale } = useI18n();
  const zh = locale === "zh";
  const { whoami, scope } = useConnection();
  const client = useQueryClient();
  const [input, setInput] = useState("");
  const canSubmit =
    hasRole(whoami, "operator") &&
    (!run.initiator_id || run.initiator_id === whoami?.subject || whoami?.roles?.includes("admin"));
  const submit = useMutation({
    mutationFn: async (raw: string) => {
      let value: unknown;
      try {
        value = JSON.parse(raw);
      } catch {
        value = raw;
      }
      const result = commandStatus(await getAppBridge().ProvideInput(run.id, run.version, value));
      if (result?.status === "REJECTED") throw new Error(result.reject_reason || t("run.controlFailed"));
      if (result?.status !== "APPLIED" && result?.status !== "PENDING")
        throw new Error(t("run.controlUnknown"));
    },
    onSuccess: () => setInput(""),
    onSettled: () => {
      void client.invalidateQueries({ queryKey: qk.projection(scope, run.id) });
      void client.invalidateQueries({ queryKey: qk.runSteps(scope, run.id) });
      void client.invalidateQueries({ queryKey: ["transcript", scope] });
    },
  });
  const waiting = disabled || submit.isPending || submit.isSuccess;
  const send = () => {
    if (!waiting && canSubmit && input.trim()) submit.mutate(input.trim());
  };
  if (!canSubmit) return <p className="note">{t("action.noControls")}</p>;
  return (
    <div className="run-workflow__section">
      <label className="field">
        <span>{zh ? "步骤输入" : "Step input"}</span>
        <textarea
          className="textarea mono"
          rows={3}
          maxLength={60000}
          value={input}
          placeholder={zh ? "可输入 JSON 或普通文本" : "Enter JSON or plain text"}
          onChange={(event) => setInput(event.target.value)}
          disabled={waiting}
          onKeyDown={(event) => {
            if (event.key === "Enter" && (event.metaKey || event.ctrlKey) && !event.nativeEvent.isComposing) {
              event.preventDefault();
              send();
            }
          }}
        />
      </label>
      <div className="block-actions">
        <button
          type="button"
          className="btn btn-sm btn-primary"
          disabled={waiting || !input.trim()}
          onClick={send}
        >
          {zh ? "提交输入" : "Submit input"}
        </button>
        <span className="note">
          {zh
            ? "优先解析为 JSON，解析失败时按文本提交。"
            : "Valid JSON is parsed. Other input is sent as text."}
        </span>
      </div>
      {submit.error && <ErrorMessage error={toDesktopError(submit.error)} />}
      {submit.isSuccess && <p role="status">{t("run.controlAccepted")}</p>}
    </div>
  );
}

function GeneratedPlan({ step }: { step: RunWorkflow["plans"][number] }) {
  const { t, locale } = useI18n();
  const zh = locale === "zh";
  const plan = step.artifact;
  const analysis = plan?.analysis;
  const label = step.review
    ? zh
      ? "审核生成的计划"
      : "Review generated plan"
    : plan?.mode === "flow"
      ? zh
        ? "生成的运行手册"
        : "Generated runbook"
      : zh
        ? "调查计划"
        : "Planned investigation";
  const stats = [
    [zh ? "节点" : "Nodes", plan?.flow?.nodes?.length],
    [zh ? "副作用" : "Side effects", analysis?.side_effects],
    [zh ? "运行上限" : "Max runs", analysis?.estimated_runs],
    [zh ? "模型调用上限" : "Max model calls", analysis?.estimated_model_calls],
    [zh ? "输出令牌上限" : "Max output tokens", analysis?.estimated_output_tokens],
  ];
  return (
    <section className="run-workflow__section">
      <div className="meta-row">
        <strong>{label}</strong>
        {analysis?.highest_risk && <span className="chip">{analysis.highest_risk}</span>}
        {step.status && <span className="chip">{step.status}</span>}
        {plan?.fallback && <span className="chip chip--warning">{zh ? "回退方案" : "Fallback"}</span>}
      </div>
      {!plan && <p className="note note--warning">{t("common.notAvailable")}</p>}
      {plan?.rationale && <p>{plan.rationale}</p>}
      <div className="meta-row">
        {stats.map(
          ([name, value]) =>
            value !== undefined && (
              <span key={name}>
                {name} · {value}
              </span>
            ),
        )}
      </div>
      {analysis?.findings?.map((finding, i) => (
        <p className={finding.severity === "error" ? "note note--danger" : "note note--warning"} key={i}>
          {finding.code || finding.severity} · {finding.message}
        </p>
      ))}
      {plan?.validation_errors?.map((error, i) => (
        <p className="note note--danger" key={i}>
          {error}
        </p>
      ))}
      {plan?.plan_hash && <code>{plan.plan_hash}</code>}
      {plan && (
        <details>
          <summary>{zh ? "查看计划" : "Inspect plan"}</summary>
          <pre>{JSON.stringify(plan.flow ?? plan, null, 2)}</pre>
        </details>
      )}
    </section>
  );
}

function FlowNodes({ flow }: { flow: NonNullable<RunWorkflow["flow"]> }) {
  const zh = useI18n().locale === "zh";
  const states = flow.state.nodes ?? {};
  const current = flow.current_node || flow.state.current;
  const attempts = new Map<string, NonNullable<typeof flow.nodes>>();
  for (const node of flow.nodes ?? []) {
    if (!attempts.has(node.node_id)) attempts.set(node.node_id, []);
    attempts.get(node.node_id)?.push(node);
  }
  const order = new Set([...(flow.state.order ?? []), ...attempts.keys(), ...Object.keys(states)]);
  return (
    <section className="run-workflow__section">
      <strong>
        {zh ? "流程" : "Flow"} · {flow.status} {current}
      </strong>
      {Array.from(order, (id) => {
        const state = states[id];
        const entries = attempts.get(id) ?? [];
        const last = entries.sort((a, b) => (a.attempt ?? 0) - (b.attempt ?? 0)).at(-1);
        const error = state?.error || last?.error;
        const output = state?.output;
        if (!state && !last) return null;
        return (
          <details key={id} className="run-workflow__node" data-current={id === current} open={!!error}>
            <summary>
              {id} {last?.node_type} · {state?.status || last?.status || "PENDING"}
              {entries.length > 1 && <span className="chip">×{entries.length}</span>}
            </summary>
            {entries.map(
              (node, i) =>
                node.child_run_id && (
                  <p key={i} className="mono">
                    {node.child_run_id}
                  </p>
                ),
            )}
            {error && <p className="note note--danger">{error}</p>}
            {output !== undefined && (
              <pre>{typeof output === "string" ? output : JSON.stringify(output, null, 2)}</pre>
            )}
            {!error && output === undefined && <p className="note">{zh ? "暂无输出" : "No output yet"}</p>}
          </details>
        );
      })}
    </section>
  );
}

export function RunWorkflowPanel({ data, allowInput }: { data: RunWorkflow; allowInput: boolean }) {
  const { t } = useI18n();
  const { run, plans, trace, models, flow } = data;
  const [traceOpen, setTraceOpen] = useState(false);
  return (
    <div className="run-workflow">
      {data.partial && <p className="note note--warning">{t("common.partialData")}</p>}
      {models.length > 0 && <p className="note">{models.join(", ")}</p>}
      {run.failure_reason && <p className="note note--danger">{run.failure_reason}</p>}
      {plans.map((step) => (
        <GeneratedPlan key={step.id} step={step} />
      ))}
      {flow && <FlowNodes flow={flow} />}
      {run.status === "WAITING_INPUT" && <StepInput key={run.version} run={run} disabled={!allowInput} />}
      {trace.length > 0 && (
        <details onToggle={(event) => setTraceOpen(event.currentTarget.open)}>
          <summary>{t("trace.steps", { count: trace.length })}</summary>
          {traceOpen && (
            <div className="trace-timeline">
              {trace.map((step) => (
                <TraceStep key={step.id} step={step} />
              ))}
            </div>
          )}
        </details>
      )}
      {!data.partial && !plans.length && !flow && !trace.length && run.status !== "WAITING_INPUT" && (
        <p className="note">{t("trace.empty")}</p>
      )}
    </div>
  );
}
