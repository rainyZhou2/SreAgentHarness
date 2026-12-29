import { z } from "zod";
import { DataContractError } from "./errors";
import { parseRunWorkflow, type WorkHistory } from "./workflow";

const assignment = z.object({
  stage_id: z.string().min(1).max(256),
  runs: z.array(z.object({ run_id: z.string().regex(/^[a-zA-Z0-9_-]{1,128}$/) })).max(256),
});
const call = z.object({ name: z.string().min(1).max(256), args: z.unknown() });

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

function ordered(value: unknown, depth = 0): unknown {
  if (depth > 32) throw new DataContractError("Tool arguments exceed inspection depth");
  if (Array.isArray(value)) return value.map((v) => ordered(v, depth + 1));
  if (!value || typeof value !== "object") return value;
  return Object.fromEntries(Object.entries(value).sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0)
    .map(([key, v]) => [key, ordered(v, depth + 1)]));
}

export function inspectRun(raw: unknown, workID: string, generation: number, stageID: string, runID: string) {
  const data = parseRunWorkflow(raw, runID);
  const owner = data.run.work_owner;
  if (owner?.work_id !== workID || owner.generation !== generation || owner.stage_id !== stageID) {
    throw new DataContractError("Unbound Work run");
  }
  const previous = new Map<string, string>();
  const sequences = new Set<number>();
  const steps = data.trace.flatMap((step) => {
    if (step.run_id !== runID || !Number.isSafeInteger(step.seq) || step.seq < 1 || sequences.has(step.seq)) {
      throw new DataContractError("Ambiguous step identity");
    }
    sequences.add(step.seq);
    if (step.status !== "SUCCEEDED" && step.status !== "FAILED") return [];
    const tool = step.kind === "tool" ? call.safeParse(step.input).data : undefined;
    let changed: boolean | undefined;
    if (tool && tool.args !== undefined) {
      const args = JSON.stringify(ordered(tool.args));
      const before = previous.get(tool.name);
      if (before !== undefined) changed = args !== before;
      previous.set(tool.name, args);
    }
    return [{
      seq: step.seq, name: tool?.name ?? step.executor_name, status: step.status,
      kind: step.kind, node: step.flow_node_id, snapshot: step.context_snapshot_id,
      changed, recorded: step.output != null,
    }];
  });
  return {
    partial: data.partial,
    version: data.run.version,
    costs: Object.entries(data.cost?.cost_micros_by_model ?? {}),
    unknown: data.cost?.attempts_with_unknown_usage,
    steps,
  };
}
