import { z } from "zod";

import { getAppBridge } from "./bridge";
import { DataContractError, toDesktopError } from "./errors";

function decode<T extends z.ZodTypeAny>(schema: T, raw: unknown, context: string): z.output<T> {
  const result = schema.safeParse(raw);
  if (!result.success) {
    throw new DataContractError(
      `${context}: ${result.error.issues[0]?.path.join(".")} ${result.error.issues[0]?.message}`,
    );
  }
  return result.data;
}

const strings = z.array(z.string());
const policy = z.object({
  risk: z.enum(["R0", "R1", "R2", "R3"]),
  target_arg: z.string().optional(),
  trust: z.string().optional(),
});

// Keep only write-only field names, even if an older server returns values.
const spec = z.object({
  description: z.string().optional(),
  mode: z.enum(["always", "manual", ""]).optional(),
  instructions: z.string().optional(),
  provider: z.string().optional(),
  endpoint: z.string().optional(),
  api_key: z
    .string()
    .optional()
    .transform((value) => (value === undefined ? undefined : "")),
  max_results: z.number().optional(),
  url: z.string().optional(),
  method: z.enum(["GET", "POST"]).optional(),
  risk: policy.shape.risk.optional(),
  target_arg: z.string().optional(),
  trust: z.string().optional(),
  timeout: z.string().optional(),
  input_schema: z.record(z.unknown()).optional(),
  headers: z
    .record(z.string())
    .optional()
    .transform((value) => Object.keys(value ?? {})),
  command: z.string().optional(),
  args: strings.optional(),
  env: strings.optional().transform((value) => value?.map((entry) => entry.split("=", 1)[0] + "=")),
  call_timeout: z.string().optional(),
  max_output_bytes: z.number().optional(),
  allow: z
    .record(policy)
    .nullish()
    .transform((value) => value ?? {}),
});

const extension = z.object({
  name: z.string().min(1),
  enabled: z.boolean(),
  version: z.number().int().positive().safe().optional(),
  spec,
  updated_at: z.string().optional(),
  updated_by: z.string().optional(),
  status: z
    .object({
      state: z.string(),
      error: z.string().optional(),
      tools: strings.optional(),
      missing: strings.optional(),
    })
    .nullish(),
});

function list<T extends z.ZodTypeAny>(entry: T) {
  return z
    .array(entry)
    .nullish()
    .transform((items) => items ?? []);
}

const extensions = z.object({
  skills: list(extension),
  http_tools: list(extension),
  mcp_servers: list(extension),
  web_tools: list(extension),
});

export type Extension = z.infer<typeof extension>;
export type ToolPolicy = z.infer<typeof policy>;
export const extensionKinds = {
  mcp: "mcp-servers",
  http: "http-tools",
  web: "web-tools",
  skills: "skills",
} as const;
export type ExtensionTab = keyof typeof extensionKinds;

export function parseExtensions(raw: unknown) {
  const data = decode(extensions, raw, "extensions");
  return { mcp: data.mcp_servers, http: data.http_tools, web: data.web_tools, skills: data.skills };
}

const remoteTool = z.object({
  name: z.string().min(1),
  description: z.string().optional(),
  input_schema: z.object({ properties: z.record(z.unknown()).nullish() }).nullish(),
  read_only_hint: z.boolean().optional(),
  destructive_hint: z.boolean().optional(),
});
export type RemoteTool = z.infer<typeof remoteTool>;
const probeResult = z.object({ tools: z.array(remoteTool).nullable() });

export async function probeMCP(name: string, spec: Record<string, unknown> | null) {
  const response = await getAppBridge().ProbeMCP(name, spec);
  return decode(probeResult, response, "MCP tools").tools ?? [];
}

const plugin = z.object({ kind: z.string(), name: z.string() });
const inventory = z.object({
  kinds: list(z.object({ name: z.string(), multi: z.boolean().optional(), doc: z.string().optional() })),
  compiled: list(
    plugin.extend({
      doc: z.string().optional(),
      description: z.string().optional(),
      version: z.string().optional(),
    }),
  ),
  active: list(plugin.extend({ instance: z.string().optional(), state: z.string().optional() })),
  tools: list(z.string()),
});

export async function pluginInventory() {
  return decode(inventory, await getAppBridge().Plugins(), "plugin inventory");
}

const ref = z.string().min(1);
const graphNode = z.object({
  ref,
  kind: z.string(),
  label: z.string().optional(),
  attrs: z.record(z.unknown()).nullish(),
});
const edge = z.object({
  src: ref,
  dst: ref,
  relation: z.string(),
  source: z.string().optional(),
});
const graph = z.object({
  nodes: z
    .array(graphNode)
    .nullable()
    .transform((items) => items ?? []),
  edges: list(edge),
  truncated: z.boolean().optional(),
});

export type GraphData = z.infer<typeof graph>;
export type GraphEdge = z.infer<typeof edge>;
export type GraphLocation = { focus?: string; search?: string };

export async function loadGraph({ focus, search }: GraphLocation, kinds: string[]) {
  const app = getAppBridge();
  // Projection refresh can fail independently of a viewer's read access.
  let refreshError;
  try {
    await app.Capabilities(30);
  } catch (cause) {
    refreshError = toDesktopError(cause);
  }
  const raw = focus ? await app.GraphNeighborhood(focus, 2) : await app.GraphSearch(search ?? "", kinds, 60);
  return { ...decode(graph, raw, "graph"), refreshError };
}

export async function changeRelation({ src, dst, relation }: GraphEdge, action: "add" | "remove") {
  const app = getAppBridge();
  if (action === "add") {
    await app.GraphRelate(src, dst, relation, 1);
  } else {
    await app.GraphUnrelate(src, dst, relation);
  }
}
