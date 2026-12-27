import { z } from "zod";

import { DataContractError } from "./errors";
import { incidentHandoffSchema } from "./incident";
import { parseWorkHistory } from "./workflow";
import type {
  ActionApprovalCard,
  AuditEntry,
  InvalidatedRecommendationView,
  ParsedApprovals,
  ParsedTranscript,
  ParsedWorks,
  PendingApproval,
  Revocation,
  RoleBinding,
  SessionSummary,
  Settings,
  ToolInfo,
  TurnView,
  Whoami,
  WorkAction,
  WorkAttributionView,
  WorkStage,
  WorkSummary,
  WorkViewData,
} from "./types";

const credentialsSchema = z
  .object({
    mode: z.string().optional(),
    tenant: z.string().optional(),
    actor: z.string().optional(),
    roles: z.string().optional(),
    token: z.string().optional(),
  })
  .passthrough();

const settingsSchema = z
  .object({
    server_url: z.string().optional().default(""),
    creds: credentialsSchema.optional().default({}),
    mode: z.string().optional(),
    local_data_dir: z.string().optional(),
    model_provider: z.string().optional(),
    model_base_url: z.string().optional(),
    model_name: z.string().optional(),
    language: z.string().optional(),
    signed_out: z.boolean().optional(),
    // Preferences are embedded in the Go Settings struct, not nested.
    theme: z.string().optional(),
    no_glass: z.boolean().optional(),
    notify_off: z.boolean().optional(),
    poll_seconds: z.number().optional(),
  })
  .passthrough();

const whoamiSchema = z
  .object({
    supports_tool_approval_mode: z.boolean().optional(),
    tenant: z.string().optional(),
    subject: z.string().optional(),
    roles: z.array(z.string()).optional(),
    scope: z.object({
      resources: z.array(z.string()).optional(),
      max_risk: z.string().optional(),
      event_sources: z.array(z.string()).optional(),
      event_types: z.array(z.string()).optional(),
    }).optional(),
    method: z.string().optional(),
  })
  .passthrough();

const toolCatalogSchema = z.object({
  profile: z.string().optional(),
  tools: z.array(z.object({
    name: z.string().min(1),
    description: z.string().optional(),
    risk: z.string().optional(),
    source: z.string().optional(),
    trust: z.string().optional(),
    target_arg: z.string().optional(),
    input_schema: z.unknown(),
    enabled: z.boolean(),
    allowed_by_profile: z.boolean().optional(),
  })),
});

export function parseToolCatalog(raw: unknown): { profile?: string; tools: ToolInfo[] } {
  const result = toolCatalogSchema.safeParse(raw);
  if (!result.success) {
    throw new DataContractError(`tool catalog: ${firstIssue(result.error)}`);
  }
  const { profile, tools } = result.data;
  return {
    profile,
    tools: tools.map((tool) => ({
      ...tool,
      enabled: tool.enabled && tool.allowed_by_profile !== false,
    })),
  };
}

const sessionSchema = z
  .object({
    id: z.string().min(1),
    title: z.string().nullable().optional(),
    status: z.string().optional(),
    profile_id: z.string().optional(),
    default_branch_id: z.string().optional(),
    created_at: z.string().optional(),
    last_activity_at: z.string().optional(),
    turns: z.number().optional(),
    active_turns: z.number().optional(),
  })
  .passthrough();

const approvalSchema = z
  .object({
    id: z.string().min(1),
    run_id: z.string().min(1),
    session_id: z.string().optional(),
    session_title: z.string().optional(),
    initiator_id: z.string().optional(),
    action_intent_id: z.string().min(1),
    step_id: z.string().min(1),
    action_hash: z.string().min(1),
    risk_class: z.string().min(1),
    tool_name: z.string().min(1),
    target: z.string(),
    required_approvals: z.number(),
    status: z.string().min(1),
    expires_at: z.string().min(1),
    created_at: z.string().min(1),
  })
  .passthrough();

const auditSchema = z
  .object({
    actor_type: z.string(),
    actor_id: z.string(),
    action: z.string(),
    resource_type: z.string(),
    resource_id: z.string().optional(),
    outcome: z.string(),
    trace_id: z.string().optional(),
    occurred_at: z.string(),
  })
  .passthrough();

const roleBindingSchema = z
  .object({
    principal_id: z.string().min(1),
    role: z.string().min(1),
    created_by: z.string(),
    created_at: z.string(),
  })
  .passthrough();

const revocationSchema = z
  .object({
    id: z.string().min(1),
    scope: z.string(),
    scope_id: z.string(),
    version: z.number(),
    actor_id: z.string(),
    reason: z.string(),
    created_at: z.string(),
  })
  .passthrough();

const workStageSchema = z
  .object({
    id: z.string().min(1),
    type: z.string().optional(),
    phase: z.string().optional(),
    status: z.string().optional(),
  })
  .passthrough();

const workOutcomeSchema = z.object({
  verdict: z.string(),
  reasons: z.array(z.string()).nullish().transform((reasons) => reasons ?? []),
});

const workActionSchema = z
  .object({
    work_id: z.string().optional(),
    id: z.string().min(1),
    name: z.string().optional(),
    action_name: z.string().optional(),
    target: z.string().optional(),
    target_ref: z.string().optional(),
    state: z.string(),
    risk: z.string(),
    intent_hash: z.string().optional(),
    may_have_dispatched: z.boolean().optional(),
    needs_human: z.boolean().optional(),
  })
  .passthrough()
  .transform((item): WorkAction => ({
    id: item.id,
    name: item.name ?? item.action_name ?? "",
    target: item.target ?? item.target_ref ?? "",
    state: item.state,
    risk: item.risk,
    ...(item.intent_hash ? { intent_hash: item.intent_hash } : {}),
    ...(item.may_have_dispatched !== undefined ? { may_have_dispatched: item.may_have_dispatched } : {}),
    ...(item.needs_human !== undefined ? { needs_human: item.needs_human } : {}),
  }));

const approvalCardSchema = z
  .object({
    action_id: z.string().min(1),
    state: z.string().optional(),
    expires_at: z.string().datetime({ offset: true }).optional(),
    work_id: z.string().optional(),
    generation: z.number().optional(),
    action_name: z.string().optional(),
    target_ref: z.string().optional(),
    target_version: z.string().optional(),
    intent_hash: z.string().min(1),
    risk: z.string().optional(),
    verification_window: z.string().optional(),
    stable_for: z.string().optional(),
    preview: z
      .object({
        provenance: z.string(),
        diffs: z
          .array(
            z.object({
              field: z.string(),
              before: z.string(),
              after: z.string(),
            }),
          )
          .optional(),
        estimated_impact: z.string().optional(),
        rollback_prerequisite: z.string().optional(),
      })
      .optional(),
  })
  .passthrough();

const workAttributionSchema = z
  .object({
    change_effect: z.string(),
    user_recovery: z.string(),
    root_cause: z.string(),
    actions: z
      .array(
        z.object({
          action_id: z.string(),
          action_name: z.string().optional(),
          target: z.string().optional(),
          change_effect: z.string().optional(),
          contribution: z.string(),
          reasons: z.array(z.string()).optional(),
        }),
      )
      .optional(),
  })
  .passthrough();

const invalidatedRecommendationSchema = z
  .object({
    template: z.string(),
    template_version: z.number().optional(),
    action: z.string(),
    version: z.string().optional(),
    target: z.string(),
    prior_verified: z.number().optional(),
    overturned_by_work_ids: z.array(z.string()).optional(),
    reasons: z.array(z.string()).optional(),
  })
  .passthrough();

const workSummarySchema = z
  .object({
    id: z.string().min(1),
    title: z.string().optional().default(""),
    kind: z.string().optional(),
    status: z.string().min(1),
    queue: z.string().optional(),
    stage: z.number().optional(),
    generation: z.number().optional(),
    runs_started: z.number().optional(),
    replans: z.number().optional(),
    cost_micros: z.number().optional(),
    reason: z.string().optional(),
    updated_at: z.string().optional(),
    created_at: z.string().optional(),
    version: z.number().optional(),
    goal: z
      .object({
        intent: z.string().optional(),
        description: z.string().optional(),
        subject_refs: z.array(z.string()).optional(),
      })
      .passthrough()
      .optional(),
    template: z
      .object({ stages: z.array(workStageSchema).optional() })
      .passthrough()
      .optional(),
  })
  .passthrough();

const turnSchema = z
  .object({
    id: z.string().min(1),
    seq: z.number().optional(),
    status: z.string().optional(),
    run_id: z.string().optional(),
    text: z.string().optional(),
    created_at: z.string().optional(),
  })
  .passthrough();

export interface ParsedSessions {
  nextCursor?: string;
  sessions: SessionSummary[];
  skipped: number;
}

function firstIssue(error: z.ZodError): string {
  const issue = error.issues[0];
  if (!issue) {
    return "invalid payload";
  }
  const path = issue.path.join(".");
  return path === "" ? issue.message : `${path}: ${issue.message}`;
}

export function parseSettings(raw: unknown): Settings {
  const result = settingsSchema.safeParse(raw ?? {});
  if (!result.success) {
    throw new DataContractError(`settings: ${firstIssue(result.error)}`);
  }
  return result.data;
}

export function parseWhoami(raw: unknown): Whoami {
  const result = whoamiSchema.safeParse(raw ?? {});
  if (!result.success) {
    throw new DataContractError(`principal: ${firstIssue(result.error)}`);
  }
  return result.data;
}

export function parseSessions(raw: unknown): ParsedSessions {
  if (!raw || typeof raw !== "object" || !Array.isArray((raw as { sessions?: unknown }).sessions)) {
    throw new DataContractError("session list: sessions array is missing");
  }
  const sessions: SessionSummary[] = [];
  let skipped = 0;
  for (const item of (raw as { sessions: unknown[] }).sessions) {
    const result = sessionSchema.safeParse(item);
    if (result.success) {
      sessions.push(result.data);
    } else {
      skipped += 1;
    }
  }
  const cursor = (raw as { next_cursor?: unknown }).next_cursor;
  if (cursor !== undefined && (typeof cursor !== "string" || cursor.length > 4096)) {
    throw new DataContractError("invalid session cursor");
  }
  return { sessions, skipped, nextCursor: cursor || undefined };
}

export function parseApprovals(raw: unknown): ParsedApprovals {
  if (!raw || typeof raw !== "object" || !Array.isArray((raw as { approvals?: unknown }).approvals)) {
    throw new DataContractError("approvals: approvals array is missing");
  }
  const approvals: PendingApproval[] = [];
  let skipped = 0;
  for (const item of (raw as { approvals: unknown[] }).approvals) {
    const result = approvalSchema.safeParse(item);
    if (result.success) {
      approvals.push(result.data);
    } else {
      skipped += 1;
    }
  }
  return { approvals, skipped };
}

export function parseAudit(raw: unknown): { entries: AuditEntry[]; skipped: number } {
  if (!raw || typeof raw !== "object" || !Array.isArray((raw as { entries?: unknown }).entries)) {
    throw new DataContractError("audit: entries array is missing");
  }
  const entries: AuditEntry[] = [];
  let skipped = 0;
  for (const item of (raw as { entries: unknown[] }).entries) {
    const parsed = auditSchema.safeParse(item);
    if (parsed.success) {
      entries.push(parsed.data);
    } else {
      skipped += 1;
    }
  }
  return { entries, skipped };
}

export function parseRoleBindings(raw: unknown): { bindings: RoleBinding[]; skipped: number } {
  if (!raw || typeof raw !== "object" || !Array.isArray((raw as { bindings?: unknown }).bindings)) {
    throw new DataContractError("role bindings: bindings array is missing");
  }
  const bindings: RoleBinding[] = [];
  let skipped = 0;
  for (const item of (raw as { bindings: unknown[] }).bindings) {
    const parsed = roleBindingSchema.safeParse(item);
    if (parsed.success) {
      bindings.push(parsed.data);
    } else {
      skipped += 1;
    }
  }
  return { bindings, skipped };
}

export function parseRevocations(raw: unknown): { revocations: Revocation[]; skipped: number } {
  if (!raw || typeof raw !== "object" || !Array.isArray((raw as { revocations?: unknown }).revocations)) {
    throw new DataContractError("revocations: revocations array is missing");
  }
  const revocations: Revocation[] = [];
  let skipped = 0;
  for (const item of (raw as { revocations: unknown[] }).revocations) {
    const parsed = revocationSchema.safeParse(item);
    if (parsed.success) {
      revocations.push(parsed.data);
    } else {
      skipped += 1;
    }
  }
  return { revocations, skipped };
}

export function parseWorks(raw: unknown): ParsedWorks {
  if (!raw || typeof raw !== "object" || !("items" in raw)) {
    throw new DataContractError("works: items array is missing");
  }
  const rawItems = (raw as { items: unknown }).items;
  if (rawItems === null) {
    return { items: [], skipped: 0 };
  }
  if (!Array.isArray(rawItems)) {
    throw new DataContractError("works: items array is missing");
  }
  const items: WorkSummary[] = [];
  let skipped = 0;
  for (const item of rawItems) {
    const result = workSummarySchema.safeParse(item);
    if (result.success) {
      items.push(result.data);
    } else {
      skipped += 1;
    }
  }
  return { items, skipped };
}

export function parseWorkView(raw: unknown): WorkViewData {
  if (!raw || typeof raw !== "object") {
    throw new DataContractError("work view: payload is not an object");
  }
  const record = raw as Record<string, unknown>;
  const work = workSummarySchema.safeParse(record.work);
  if (!work.success) {
    throw new DataContractError("work view: work is missing or invalid");
  }
  const view =
    record.view && typeof record.view === "object"
      ? (record.view as Record<string, unknown>)
      : undefined;
  let summary = work.data;
  let incident: WorkViewData["incident"];
  const snapshot = view?.incident;
  if (snapshot && typeof snapshot === "object" && "handoff" in snapshot) {
    const parsed = incidentHandoffSchema.safeParse(snapshot);
    // The bridge fetches the Work separately before reading the transactional view.
    const current = view?.work === undefined ? work : workSummarySchema.safeParse(view.work);
    if (
      !parsed.success ||
      !current.success ||
      current.data.kind !== "incident" ||
      current.data.id !== work.data.id ||
      (current.data.generation ?? 0) < (work.data.generation ?? 0) ||
      (current.data.version ?? 0) < (work.data.version ?? 0) ||
      parsed.data.work_id !== current.data.id ||
      parsed.data.generation !== current.data.generation ||
      (parsed.data.duty && parsed.data.duty.generation !== parsed.data.generation)
    ) {
      throw new DataContractError("work view: invalid or mismatched incident handoff");
    }
    summary = current.data;
    incident = parsed.data;
  }
  const actionsRaw = Array.isArray(record.actions)
    ? record.actions
    : view && Array.isArray(view.actions)
      ? view.actions
      : [];
  const history = parseWorkHistory(record);
  const actions: WorkAction[] = [];
  for (const item of actionsRaw) {
    const parsed = workActionSchema.safeParse(item);
    if (parsed.success && (item.work_id === undefined || item.work_id === summary.id)) {
      actions.push(parsed.data);
    } else {
      history.partial = true;
    }
  }
  const stagesRaw = view && Array.isArray(view.stages) ? view.stages : work.data.template?.stages ?? [];
  const stages: WorkStage[] = [];
  for (const item of stagesRaw) {
    const parsed = workStageSchema.safeParse(item);
    if (parsed.success) {
      stages.push(parsed.data);
    }
  }
  const outcome = workOutcomeSchema.safeParse(view?.last_outcome);
  const approvalCards: Record<string, ActionApprovalCard> = {};
  if (record.approval_cards && typeof record.approval_cards === "object") {
    for (const [aid, rawCard] of Object.entries(record.approval_cards as Record<string, unknown>)) {
      const parsed = approvalCardSchema.safeParse(rawCard);
      if (parsed.success) {
        approvalCards[aid] = parsed.data;
      }
    }
  }
  let attribution: WorkAttributionView | undefined;
  if (record.experience && typeof record.experience === "object") {
    const exp = record.experience as Record<string, unknown>;
    const parsedAttr = workAttributionSchema.safeParse(exp.attribution);
    if (parsedAttr.success &&
      (exp.work_id === undefined || exp.work_id === summary.id) &&
      (exp.generation === undefined || exp.generation === summary.generation)) {
      attribution = parsedAttr.data;
    } else if (exp.attribution != null) {
      history.partial = true;
    }
    if (exp.incomplete === true) history.partial = true;
  }
  const invalidated: InvalidatedRecommendationView[] = [];
  if (Array.isArray(record.invalidated_recommendations)) {
    for (const item of record.invalidated_recommendations) {
      const parsedInv = invalidatedRecommendationSchema.safeParse(item);
      if (parsedInv.success) {
        invalidated.push(parsedInv.data);
      }
    }
  }
  return {
    history,
    work: summary,
    ...(incident ? { incident } : {}),
    ...(typeof view?.waiting_on === "string" ? { waiting_on: view.waiting_on } : {}),
    ...(Array.isArray(view?.controls)
      ? { controls: view.controls.filter((item): item is string => typeof item === "string") }
      : {}),
    ...(stages.length > 0 ? { stages } : {}),
    ...(actions.length > 0 ? { actions } : {}),
    ...(Object.keys(approvalCards).length > 0 ? { approval_cards: approvalCards } : {}),
    ...(attribution ? { attribution } : {}),
    ...(invalidated.length > 0 ? { invalidated_recommendations: invalidated } : {}),
    ...(outcome.success ? { outcome: outcome.data } : {}),
    ...(record.errors && typeof record.errors === "object"
      ? { errors: record.errors as Record<string, string> }
      : {}),
  };
}

export function parseTranscript(raw: unknown): ParsedTranscript {
  if (!raw || typeof raw !== "object") {
    throw new DataContractError("transcript: payload is not an object");
  }
  const record = raw as Record<string, unknown>;
  if (!Array.isArray(record.turns)) {
    throw new DataContractError("transcript: turns array is missing");
  }
  const turns: TurnView[] = [];
  let skippedTurns = 0;
  for (const item of record.turns) {
    const result = turnSchema.safeParse(item);
    if (result.success) {
      turns.push(result.data);
    } else {
      skippedTurns += 1;
    }
  }
  const branchID = typeof record.branch_id === "string" ? record.branch_id : undefined;
  return branchID === undefined ? { turns, skippedTurns } : { turns, branchID, skippedTurns };
}

export function parseCreateSession(raw: unknown): { id: string } {
  if (!raw || typeof raw !== "object") {
    throw new DataContractError("create session: payload is not an object");
  }
  const session = (raw as Record<string, unknown>).session;
  if (!session || typeof session !== "object") {
    throw new DataContractError("create session: session object is missing");
  }
  const id = (session as Record<string, unknown>).id;
  if (typeof id !== "string" || id === "") {
    throw new DataContractError("create session: session.id is missing");
  }
  return { id };
}

export function parseSendMessage(raw: unknown): { turnID?: string; runID?: string } {
  if (!raw || typeof raw !== "object") {
    throw new DataContractError("send message: payload is not an object");
  }
  const turn = (raw as Record<string, unknown>).turn;
  if (!turn || typeof turn !== "object") {
    throw new DataContractError("send message: turn object is missing");
  }
  const record = turn as Record<string, unknown>;
  return {
    ...(typeof record.id === "string" ? { turnID: record.id } : {}),
    ...(typeof record.run_id === "string" ? { runID: record.run_id } : {}),
  };
}
