import { useMemo } from "react";

import type { ToolInfo } from "../../bridge/types";

export interface SlashSkill {
  kind: "skill";
  name: string;
  description: string;
  manual: boolean;
}

export interface SlashTool {
  kind: "tool";
  name: string;
  description: string;
  risk: string;
  arguments: string;
}

export type SlashItem = SlashSkill | SlashTool;

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

function parseSkills(raw: unknown): SlashSkill[] {
  if (!isRecord(raw) || !Array.isArray(raw.skills)) {
    return [];
  }
  const out: SlashSkill[] = [];
  for (const item of raw.skills) {
    if (!isRecord(item) || item.enabled === false || typeof item.name !== "string" || item.name === "") {
      continue;
    }
    const spec = isRecord(item.spec) ? item.spec : {};
    out.push({
      kind: "skill",
      name: item.name,
      description: typeof spec.description === "string" ? spec.description : "",
      manual: spec.mode === "manual",
    });
  }
  return out;
}

function argumentTemplate(tool: ToolInfo): string {
  let schema = tool.input_schema;
  if (typeof schema === "string") {
    try {
      schema = JSON.parse(schema);
    } catch {
      schema = undefined;
    }
  }
  let keys: unknown[] = [];
  if (isRecord(schema)) {
    if (Array.isArray(schema.required)) keys = schema.required;
    else if (isRecord(schema.properties)) keys = Object.keys(schema.properties).slice(0, 2);
  }
  if (!keys.length && tool.target_arg) keys = tool.target_arg.split(",");
  const names = keys.filter((key): key is string => typeof key === "string" && !!key.trim());
  return JSON.stringify(Object.fromEntries(names.slice(0, 64).map((key) => [key.trim(), ""])));
}

export function useSlashData(extensions: unknown, tools: ToolInfo[] | undefined) {
  return useMemo(() => {
    const items: SlashItem[] = parseSkills(extensions);
    for (const tool of tools ?? []) {
      if (!tool.enabled) continue;
      items.push({
        kind: "tool",
        name: tool.name,
        description: tool.description ?? "",
        arguments: argumentTemplate(tool),
        risk: tool.risk ?? "",
      });
    }
    return items;
  }, [extensions, tools]);
}
