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
      manual: spec.manual === true,
    });
  }
  return out;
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
        risk: tool.risk ?? "",
      });
    }
    return items;
  }, [extensions, tools]);
}
