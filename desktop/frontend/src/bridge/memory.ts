import { z } from "zod";

import { bridge, getAppBridge } from "./bridge";
import { DataContractError, toDesktopError } from "./errors";

const count = z.number().int().nonnegative();
const version = z.number().int().positive().safe();
const refs = z
  .array(z.string())
  .nullish()
  .transform((value) => value ?? []);
const status = z.enum(["VERIFIED", "CANDIDATE", "APPROVED", "STALE"]);
const scope = z.enum(["organization", "service", "agent", "incident"]);
const preference = z
  .object({
    subject: z.string().optional(),
    title: z.string().optional(),
    content: z.string(),
    updated_at: z.string().optional(),
    status: z.string().optional(),
  })
  .refine((item) => item.title || item.subject);
const learned = z.object({
  id: z.string().min(1),
  version,
  status,
  scope,
  scope_id: z.string().optional(),
  subject: z.string().optional(),
  title: z.string(),
  content: z.string(),
  memory_type: z.string().optional(),
  trust: z.string().optional(),
  confidence: z.number().nullish(),
  source_refs: refs,
  evidence_refs: refs,
  updated_at: z.string().optional(),
  created_at: z.string().optional(),
});
const page = z.object({
  memories: z.array(learned),
  next_cursor: z.string().max(2048).optional(),
  at_limit: z.boolean().optional(),
});
const target = z.object({
  memory_id: z.string().min(1),
  version,
  title: z.string(),
  content: z.string(),
  scope,
  scope_id: z.string().optional(),
});
const suggestion = z.object({
  id: z.string().min(1),
  status: z.literal("PENDING"),
  reason: z.string(),
  signal: z.string().min(1),
  targets: z.array(target).min(1),
  keeper: target.nullish(),
  evidence: refs,
});
const run = z.object({ new_proposals: count, skipped: refs });
const saved = z.object({ redactions: count.optional() });

export type LearnedMemory = z.infer<typeof learned>;
export type LearnedStatus = z.infer<typeof status>;
export type CurationSuggestion = z.infer<typeof suggestion>;

function parse<T extends z.ZodTypeAny>(schema: T, value: unknown): z.infer<T> {
  const result = schema.safeParse(value);
  if (!result.success) throw new DataContractError("Invalid memory response");
  return result.data;
}

export async function preferences() {
  const list = parse(z.object({ memories: z.array(preference) }), await bridge.myMemories());
  return list.memories.filter((m) => !m.status || ["APPROVED", "VERIFIED", "ACTIVE"].includes(m.status));
}

export async function savePreference(key: string, value: string) {
  return parse(saved, await bridge.setMyMemory(key, value)).redactions ?? 0;
}

export async function learnedPage(status: LearnedStatus, search: string, cursor: string) {
  const result = parse(page, await getAppBridge().LearnedMemoriesPage(status, search, cursor));
  if (result.memories.some((item) => item.status !== status) || (cursor && result.next_cursor === cursor)) {
    throw new DataContractError("Invalid memory page");
  }
  return result;
}

export async function curationSuggestions() {
  try {
    const raw = await getAppBridge().CurationSuggestions();
    return parse(z.object({ proposals: z.array(suggestion) }), raw).proposals;
  } catch (error) {
    if (toDesktopError(error).status === 404) return null;
    throw error;
  }
}

export async function runCuration() {
  return parse(run, await getAppBridge().RunCuration());
}

export async function decideCuration(id: string, decision: "apply" | "dismiss") {
  await getAppBridge().DecideCuration(id, decision, "");
}

export async function reviewMemory(
  item: LearnedMemory,
  decision: "approve" | "reject" | "archive",
  reason: string,
) {
  if (decision === "approve") {
    if (item.status !== "VERIFIED") throw new DataContractError("Verification required");
    await getAppBridge().ApproveMemory(item.id, item.version);
    return;
  }
  await getAppBridge().ReviewMemory(item.id, item.status, decision, reason);
}

export async function reviseMemory(item: LearnedMemory, title: string, content: string, evidence: string) {
  const refs = evidence ? [...new Set([...item.evidence_refs, evidence])] : [];
  const raw = await getAppBridge().ReviseMemory(
    item.id,
    item.version,
    title,
    content,
    item.status === "STALE" ? "revised with new evidence" : "review revision",
    refs,
  );
  const result = parse(
    saved.extend({
      memory: z.object({ id: z.literal(item.id), version, status: z.literal("CANDIDATE") }),
    }),
    raw,
  );
  if (result.memory.version <= item.version) throw new DataContractError("Missing revised memory version");
  return result.redactions ?? 0;
}
