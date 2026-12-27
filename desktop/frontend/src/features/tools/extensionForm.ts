import { toDesktopError } from "../../bridge/errors";
import type { Extension, ExtensionTab, ToolPolicy } from "../../bridge/extensions";
import type { ToolLabel } from "./labels";

export const namePattern = /^[a-z0-9][a-z0-9_-]{0,47}$/;
export const maxBytes = 16_384;

export function formError(cause: unknown, data: FormData) {
  const error = toDesktopError(cause);
  for (const field of ["headerValue", "api_key"]) {
    for (const value of data.getAll(field)) {
      if (typeof value !== "string") continue;
      const secret = value.trim();
      if (secret) error.message = error.message.replaceAll(secret, "•••");
    }
  }
  return error;
}

export function readSpec(
  tab: ExtensionTab,
  data: FormData,
  item: Extension | undefined,
  allow: Map<string, ToolPolicy>,
  text: (key: ToolLabel) => string,
  probe = false,
): Record<string, unknown> {
  const field = (key: string) => String(data.get(key) ?? "").trim();
  const previous = item?.spec;
  const description = field("description");
  if (tab === "skills") {
    const instructions = field("instructions");
    if (!instructions || new TextEncoder().encode(instructions).length > maxBytes)
      throw new Error(text("sizeLimit"));
    return { description, instructions, mode: field("mode") };
  }
  if (tab === "web") {
    const spec: Record<string, unknown> = {
      provider: field("provider"),
      max_results: Number(field("max_results")),
    };
    if (field("endpoint")) spec.endpoint = field("endpoint");
    if (field("api_key")) spec.api_key = field("api_key");
    if (previous?.timeout) spec.timeout = previous.timeout;
    return spec;
  }

  const spec: Record<string, unknown> = {};
  const names = data.getAll("header").map((value) => String(value).trim());
  const values = data.getAll("headerValue");
  if (names.length) {
    const normalized = new Set(names.map((name) => name.toLowerCase()));
    if (normalized.size !== names.length || normalized.has("")) throw new Error(text("duplicate"));
    spec.headers = Object.fromEntries(names.map((name, index) => [name, values[index]]));
  }
  if (previous?.max_output_bytes) spec.max_output_bytes = previous.max_output_bytes;
  if (field("url")) spec.url = field("url");
  if (tab === "mcp") {
    const command = field("command");
    if (Boolean(command) === Boolean(spec.url)) throw new Error(text("mcpTransport"));
    if (command) {
      spec.command = command;
      const args = field("args");
      if (args) spec.args = previous?.args?.join(" ") === args ? previous.args : args.split(/\s+/);
      if (previous?.env?.length) spec.env = previous.env;
    }
    if (field("call_timeout")) spec.call_timeout = field("call_timeout");
    if (!probe && !allow.size) throw new Error(text("selectOne"));
    spec.allow = probe ? {} : Object.fromEntries(allow);
    return spec;
  }
  if (field("timeout")) spec.timeout = field("timeout");
  if (field("target_arg")) spec.target_arg = field("target_arg");
  if (previous?.trust) spec.trust = previous.trust;
  const method = field("method"),
    risk = field("risk");
  if (method === "GET" && risk !== "R0") throw new Error(text("readOnly"));
  if (field("input_schema")) {
    let schema: unknown;
    try {
      schema = JSON.parse(field("input_schema"));
    } catch {
      throw new Error(text("schemaInvalid"));
    }
    if (!schema || typeof schema !== "object" || !("type" in schema) || schema.type !== "object")
      throw new Error(text("schemaInvalid"));
    spec.input_schema = schema;
  }
  return { ...spec, description, method, risk };
}
