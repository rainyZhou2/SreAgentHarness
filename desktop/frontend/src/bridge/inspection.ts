import { z } from "zod";
import { DataContractError } from "./errors";
import type { WorkHistory } from "./workflow";

const assignment = z.object({
  stage_id: z.string().min(1).max(256),
  runs: z.array(z.object({ run_id: z.string().regex(/^[a-zA-Z0-9_-]{1,128}$/) })).max(256),
});

export function assignedRuns(workID: string, events: WorkHistory["events"]) {
  const runs = new Map<string, string>();
  for (const event of events) {
    if (event.work_id !== workID || event.type !== "work.runs_started" || !event.work_seq) continue;
    const result = assignment.safeParse(event.payload);
    if (!result.success) continue;
    for (const { run_id } of result.data.runs) runs.set(run_id, result.data.stage_id);
  }
  return runs;
}

const count = z.number().int().safe().nonnegative();
const label = z.string().max(256);
const timestamp = z.string().datetime({ offset: true });
const ref = z.string().regex(/^obs:step[0-9]{1,18}(\.[1-9][0-9]?)?$/);
const refs = z.array(z.string().regex(/^sha256:[a-f0-9]{16}$/)).optional();
const context = z.object({
  estimate: count, initial: count.optional(), window: count.optional(), epoch: count,
  max_output: count.optional(), template: label.optional(), compacted_before: count.optional(),
  digest_removed: z.boolean().optional(), reductions: z.array(label).optional(),
  section_tokens: z.object({ A: count.optional(), B: count.optional(), C: count.optional(), D: count.optional() }),
  evidence: refs, memory: refs, removed_memory: refs, skills: refs,
  truncated_steps: z.array(count).optional(),
  retention: z.array(z.object({
    ref, original: count, kept: count, offloaded: count.optional(),
    reason: z.enum(["protected", "full", "observation_limit", "request_limit", "history_limit"]),
  }).refine((v) => v.kept <= v.original)).optional(),
});
const route = z.object({
  alias: label, status: label, selected: z.boolean(), gap: label.optional(), context: context.optional(),
  attempts: z.array(z.object({
    attempt_no: count, endpoint: label, model: label, status: label, usage: label,
    input_tokens: count.optional(), output_tokens: count.optional(), cost_micros: count.optional(),
  })).max(32),
});
const step = z.object({
  seq: count, name: label, kind: label, node: label.optional(), snapshot: label.optional(),
  status: z.enum(["SUCCEEDED", "FAILED", "SKIPPED", "UNKNOWN", "NEEDS_HUMAN", "WAITING_APPROVAL", "CANCELLED"]), updated_at: timestamp, recorded: z.boolean(),
  gaps: z.array(label).optional(), fork_gap: label.optional(),
  calls: z.array(z.object({
    ref, name: label, outcome: label, version: label.optional(),
    window: z.enum(["included", "missing", "unknown"]), previous: ref.optional(),
    verification: label.optional(), verifies: count.optional(), offloaded: count.optional(),
    changes: z.array(z.object({ path: z.string().max(512), kind: z.enum(["added", "removed", "changed"]) })).max(512).default([]),
  })).max(16).default([]),
  models: z.array(route).default([]),
  approvals: z.array(z.object({
    id: label, status: label, risk: label, required: count, created_at: timestamp, decided_at: timestamp.optional(),
  })).default([]),
  receipts: z.array(z.object({ event: label, event_seq: count, at: timestamp })).default([]),
});
const inspection = z.object({
  run_id: label, work_owner: z.object({ work_id: label, generation: count, stage_id: label }),
  version: count.positive(), partial: z.boolean(), steps: z.array(step).max(256),
  plan: z.object({
    generation: count,
    nodes: z.array(z.object({ id: label, kind: label, status: label, next: z.array(label).default([]),
      executions: z.array(z.object({
        child_run_id: z.string().regex(/^[a-zA-Z0-9_-]{1,128}$/), attempt: count, status: label,
      })).default([]), })).max(256),
  }).optional(),
});

export function inspectRun(raw: unknown, workID: string, generation: number, stageID: string, runID: string) {
  const parsed = inspection.safeParse(raw);
  if (!parsed.success) throw new DataContractError("Invalid inspection data");
  const data = parsed.data;
  const owner = data.work_owner;
  if (data.run_id !== runID || owner.work_id !== workID || owner.generation !== generation || owner.stage_id !== stageID) {
    throw new DataContractError("Unbound Work run");
  }
  const costs = new Map<string, number>();
  let unknown = 0;
  let previous = -1;
  for (const item of data.steps) {
    if (item.seq <= previous) throw new DataContractError("Ambiguous step identity");
    previous = item.seq;
    for (const model of item.models) {
      for (const attempt of model.attempts) {
        if (attempt.usage === "UNKNOWN" || attempt.cost_micros === undefined) {
          unknown++;
        } else {
          const total = (costs.get(attempt.model) ?? 0) + attempt.cost_micros;
          if (!Number.isSafeInteger(total)) throw new DataContractError("Invalid cost total");
          costs.set(attempt.model, total);
        }
      }
    }
  }
  return { ...data, costs: Array.from(costs), unknown };
}

export type Inspection = ReturnType<typeof inspectRun>;
export type InspectionStep = Inspection["steps"][number];
