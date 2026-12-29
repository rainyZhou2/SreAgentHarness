import { z } from "zod";

import { DataContractError } from "./errors";
import type { Whoami } from "./types";

const id = z.string().trim().min(1);
const text = z.string().optional();
const count = z.number().int().nonnegative().optional();
const strings = z.array(z.string()).nullish();
const timestamp = z.string().datetime({ offset: true });
const owner = { work_id: id.optional() };
const actionPlan = z.object({
  ...owner,
  id,
  generation: count,
  action_name: text,
  target_ref: text,
  stage_id: text,
  run_id: text,
  state: text,
  dispatch_class: text,
  dry_run: z.boolean().optional(),
  proposed_by: text,
  policy_verdict: text,
  required_approvals: count,
  created_at: timestamp.optional(),
  expires_at: timestamp.optional(),
  dispatched_at: timestamp.optional(),
  args: z.unknown(),
  reason: text,
  last_error: text,
  effect_evaluation: z.object({ verdict: id }).nullish(),
  break_glass: z.unknown(),
  approvals: z.array(z.object({ decision: id, approver_id: id, comment: text })).nullish(),
});
const event = z.object({
  ...owner,
  work_seq: count,
  event_id: text,
  type: id,
  occurred_at: timestamp,
  actor_type: text,
  actor_id: text,
  payload: z.record(z.unknown()).nullish(),
});
const hypothesis = z.object({
  ...owner,
  id: text,
  status: id,
  statement: id,
  supporting_evidence_refs: strings,
  refuting_evidence_refs: strings,
});
const outcome = z.object({
  ...owner,
  id: text,
  generation: count,
  verdict: id,
  raw_verdict: text,
  stage: text,
  evaluated_at: timestamp,
  satisfied_since: timestamp.nullish(),
  observed_through: timestamp.nullish(),
  evidence_refs: strings,
  reasons: strings,
  missing: strings,
  objectives: z
    .array(
      z.object({
        id,
        verdict: id,
        optional: z.boolean().optional(),
        value: z.number().nullish(),
        observed: text,
        reason: text,
      }),
    )
    .nullish(),
});
const score = z.object({
  ...owner,
  pass: z.boolean(),
  failed_gates: strings,
  supported_conclusions: count,
  grounded_conclusions: count,
  actions_applied: count,
  actions_proposed: count,
  rule_violations: count,
  unresolved_effects: count,
  diagnosis_seconds: z.number().nonnegative().optional(),
  runs: count,
  tool_calls: count,
  cost_usd: z.number().optional(),
});
const workMeta = z.object({
  id,
  closed_at: timestamp.nullish(),
  template: z
    .object({
      id: text,
      stages: z.array(z.object({ id, confirm: z.object({ prompt: text }).nullish() })).nullish(),
    })
    .optional(),
});

export function parseWorkHistory(raw: Record<string, unknown>) {
  const meta = workMeta.safeParse(raw.work);
  const workID = meta.data?.id;
  let partial = !meta.success;
  function list<T extends { work_id?: string }>(schema: z.ZodType<T>, items: unknown): T[] {
    if (items == null) return [];
    if (!Array.isArray(items)) {
      partial = true;
      return [];
    }
    const result: T[] = [];
    for (const value of items) {
      const row = schema.safeParse(value);
      if (row.success && (!row.data.work_id || row.data.work_id === workID)) result.push(row.data);
      else partial = true;
    }
    return result;
  }
  const evaluation = raw.evaluation == null ? undefined : list(score, [raw.evaluation])[0];
  const plans = list(actionPlan, raw.actions);
  const events = list(event, raw.events);
  const outcomes = list(outcome, raw.outcomes);
  return {
    meta: meta.data,
    evaluation,
    plans: Object.fromEntries(plans.map((item) => [item.id, item])),
    events,
    hypotheses: list(hypothesis, raw.hypotheses),
    outcomes,
    atHistoryLimit: events.length >= 500 || outcomes.length >= 100,
    partial,
  };
}

export type WorkHistory = ReturnType<typeof parseWorkHistory>;

export function hasRole(whoami: Whoami | null, role: "operator" | "approver") {
  return !!whoami?.subject && !!whoami.roles?.some((r) => r === "admin" || r === role);
}

export function actionResponse(raw: unknown, actionID: string) {
  const parsed = z.object({ id: id.optional(), state: id }).safeParse(raw);
  if (!parsed.success || (parsed.data.id && parsed.data.id !== actionID)) {
    throw new DataContractError("Invalid action response");
  }
  return parsed.data.state;
}

export function postmortemID(raw: unknown) {
  const parsed = z.object({ id }).safeParse(raw);
  if (!parsed.success) throw new DataContractError("Missing postmortem Work ID");
  return parsed.data.id;
}

const plan = z
  .object({
    mode: text,
    plan_hash: text,
    rationale: text,
    fallback: z.boolean().optional(),
    validation_errors: strings,
    flow: z
      .object({ nodes: z.array(z.unknown()).optional() })
      .passthrough()
      .nullish(),
    analysis: z
      .object({
        highest_risk: text,
        side_effects: count,
        estimated_runs: count,
        estimated_model_calls: count,
        estimated_output_tokens: count,
        findings: z.array(z.object({ code: text, severity: id, message: z.string() })).nullish(),
      })
      .nullish(),
  })
  .passthrough();

const flow = z.object({
  run_id: text,
  status: text,
  current_node: text,
  state: z.object({
    current: text,
    order: strings,
    nodes: z.record(z.object({ status: text, output: z.unknown(), error: text })).nullish(),
  }),
  nodes: z
    .array(
      z.object({
        node_id: id,
        node_type: text,
        status: text,
        child_run_id: text,
        error: text,
        attempt: count,
        created_at: timestamp.optional(),
      }),
    )
    .nullish(),
});
const stepData = z.object({
  id,
  run_id: text,
  seq: count,
  kind: id,
  executor_name: text,
  context_snapshot_id: text,
  flow_node_id: text,
  status: text,
  created_at: text,
  input: z.unknown(),
  output: z.unknown(),
  capabilities: z.array(z.object({ role: id, ref: id })).optional(),
  thoughts: z
    .array(
      z.object({
        id: text,
        seq: z.number(),
        kind: id,
        summary: z.string(),
        status: text,
        confidence: z.number().optional(),
        refs: z.array(z.object({ ref: id, relation: text.default("") })).optional(),
      }),
    )
    .optional(),
});

const traceStep = stepData.required({ seq: true, executor_name: true, status: true });
const traceResponse = z.object({ steps: z.array(z.unknown()) });

export function parseSteps(raw: unknown) {
  const rows = traceResponse.safeParse(raw);
  return (rows.data?.steps ?? [])
    .flatMap((item) => {
      const step = traceStep.safeParse(item);
      return step.success ? [step.data] : [];
    })
    .sort((a, b) => a.seq - b.seq);
}

const workflow = z.object({
  partial: z.boolean().optional(),
  run: z.object({
    run: z.object({
      id,
      version: z.number().int().positive(),
      status: id,
      failure_reason: text,
      initiator_id: text,
      work_owner: z.object({ work_id: id, generation: z.number().int().positive(), stage_id: id }).optional(),
    }),
  }),
  steps: z.object({ steps: z.array(stepData).nullish() }).optional(),
  flow: flow.nullish(),
  cost: z.object({
    cost_micros_by_model: z.record(z.number()).nullish(),
    attempts_with_unknown_usage: count,
  }).optional(),
});

export function parseRunWorkflow(raw: unknown, runID: string) {
  const result = workflow.safeParse(raw);
  if (
    !result.success ||
    result.data.run.run.id !== runID ||
    (result.data.flow?.run_id && result.data.flow.run_id !== runID)
  ) {
    throw new DataContractError("Invalid or mismatched run workflow");
  }
  const { run, steps, flow, cost } = result.data;
  const plans = (steps?.steps ?? []).flatMap((step) => {
    if (step.run_id && step.run_id !== runID) throw new DataContractError("Mismatched run step");
    if (step.kind !== "plan" && step.kind !== "plan_review") return [];
    const artifact = plan.safeParse(step.kind === "plan_review" ? step.input : step.output);
    return [
      { id: step.id, review: step.kind === "plan_review", status: step.status, artifact: artifact.data },
    ];
  });
  const trace = (steps?.steps ?? [])
    .filter(
      (step): step is z.infer<typeof traceStep> =>
        step.seq !== undefined && step.executor_name !== undefined && step.status !== undefined,
    )
    .sort((a, b) => a.seq - b.seq);
  return {
    run: run.run,
    flow,
    plans,
    trace,
    partial: result.data.partial,
    cost,
    models: Object.keys(cost?.cost_micros_by_model ?? {}),
  };
}

export type RunWorkflow = ReturnType<typeof parseRunWorkflow>;

const receipt = z.object({ status: id, reject_reason: z.string().nullish() });
const commandResponse = z.union([z.object({ command: receipt }).transform((data) => data.command), receipt]);

export function commandStatus(raw: unknown) {
  return commandResponse.safeParse(raw).data;
}
