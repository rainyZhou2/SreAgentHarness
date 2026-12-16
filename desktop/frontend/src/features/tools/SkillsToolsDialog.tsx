import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useMemo, useState } from "react";

import { bridge } from "../../bridge/bridge";
import { toDesktopError, type DesktopError } from "../../bridge/errors";
import type { ToolInfo } from "../../bridge/types";
import { useToolCatalog } from "../../hooks/useToolCatalog";
import { Dialog } from "../../components/ui/Dialog";
import { ErrorMessage, ErrorState } from "../../components/ui/ErrorState";
import { Icon } from "../../components/ui/Icon";
import { StatePanel } from "../../components/ui/StatePanel";
import { useI18n } from "../../i18n/I18nProvider";
import { qk } from "../../lib/queryKeys";
import { useUiStore } from "../../state/uiStore";
import { useConnection } from "../connect/ConnectionContext";
import "./SkillsToolsDialog.css";

interface SkillInfo {
  name: string;
  description: string;
  enabled: boolean;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

function parseSkills(raw: unknown): SkillInfo[] {
  if (!isRecord(raw) || !Array.isArray(raw.skills)) {
    return [];
  }
  const out: SkillInfo[] = [];
  for (const item of raw.skills) {
    if (!isRecord(item) || typeof item.name !== "string") {
      continue;
    }
    const spec = isRecord(item.spec) ? item.spec : {};
    out.push({
      name: item.name,
      description: typeof spec.description === "string" ? spec.description : "",
      enabled: item.enabled !== false,
    });
  }
  return out;
}

function riskChipClass(risk?: string): string {
  const normalized = (risk ?? "").toUpperCase();
  if (normalized === "R0") {
    return "chip tools-risk tools-risk--r0";
  }
  if (normalized === "R1") {
    return "chip tools-risk tools-risk--r1";
  }
  if (normalized === "R2" || normalized === "R3") {
    return "chip tools-risk tools-risk--r2";
  }
  return "chip tools-risk";
}

export function SkillsToolsDialog() {
  const { t } = useI18n();
  const { scope, whoami, offline } = useConnection();
  const close = useUiStore((state) => state.closeTools);
  const queryClient = useQueryClient();
  const [tab, setTab] = useState<"tools" | "skills">("tools");
  const [search, setSearch] = useState("");
  const [error, setError] = useState<DesktopError | null>(null);
  const admin = whoami?.roles?.includes("admin") ?? false;
  const tools = useToolCatalog(scope);
  const extensions = useQuery({
    queryKey: qk.extensions(scope),
    queryFn: () => bridge.extensions(),
    staleTime: 15_000,
  });
  const toolList = tools.data?.tools ?? [];
  const skillList = useMemo(() => parseSkills(extensions.data), [extensions.data]);
  const needle = search.trim().toLowerCase();
  const filteredTools = toolList.filter(
    (tool) =>
      needle === "" ||
      tool.name.toLowerCase().includes(needle) ||
      (tool.description ?? "").toLowerCase().includes(needle),
  );
  const filteredSkills = skillList.filter(
    (skill) =>
      needle === "" ||
      skill.name.toLowerCase().includes(needle) ||
      skill.description.toLowerCase().includes(needle),
  );
  const toggle = useMutation({
    mutationFn: ({ name, enabled }: { name: string; enabled: boolean }) =>
      bridge.setToolEnabled(name, enabled),
    onSuccess: () => {
      setError(null);
      void queryClient.invalidateQueries({ queryKey: qk.tools(scope) });
    },
    onError: (cause) => setError(toDesktopError(cause)),
  });
  const current = tab === "tools" ? tools : extensions;
  const total = tab === "tools" ? filteredTools.length : filteredSkills.length;

  return (
    <Dialog icon="sparkles" title={t("tools.title")} onClose={close} wide className="dialog--tools">
      <div className="tools-toolbar">
        <p className="note">{t("tools.hint")}</p>
        <div className="tools-controls">
          <div className="tools-tabs" role="tablist">
            <button
              type="button"
              role="tab"
              aria-selected={tab === "tools"}
              onClick={() => setTab("tools")}
            >
              {t("tools.tabTools")}
              <span>{toolList.length}</span>
            </button>
            <button
              type="button"
              role="tab"
              aria-selected={tab === "skills"}
              onClick={() => setTab("skills")}
            >
              {t("tools.tabSkills")}
              <span>{skillList.length}</span>
            </button>
          </div>
          <div className="tools-search">
            <Icon name="search" size={15} className="tools-search__icon" />
            <input
              className="input"
              value={search}
              onChange={(event) => setSearch(event.target.value)}
              placeholder={t("tools.search")}
              aria-label={t("tools.search")}
            />
            {search !== "" ? (
              <button
                type="button"
                className="tools-search__clear"
                onClick={() => setSearch("")}
                aria-label={t("sidebar.clearSearch")}
              >
                <Icon name="close" size={13} />
              </button>
            ) : null}
          </div>
        </div>
      </div>

      {error ? <ErrorMessage error={error} /> : null}
      {current.isError ? (
        <ErrorState compact error={toDesktopError(current.error)} onRetry={() => void current.refetch()} />
      ) : current.isPending ? (
        <StatePanel tone="loading" title={t("common.loading")} compact />
      ) : total === 0 ? (
        <div className="tools-empty">
          <StatePanel tone="empty" icon="sparkles" title={t("tools.empty")} />
        </div>
      ) : (
        <div className="tools-list">
          {(tab === "tools" ? filteredTools : filteredSkills).map((item) => {
            const tool: ToolInfo | undefined = tab === "tools" ? item : undefined;
            const restricted = tool?.allowed_by_profile === false;
            const enabled = item.enabled;
            return (
              <div className="tools-row" key={item.name} data-enabled={enabled}>
                <span className="tools-row__icon" aria-hidden="true">
                  <Icon name={tab === "tools" ? "sliders" : "sparkles"} size={15} />
                </span>
                <div className="tools-row__main">
                  <span className="tools-row__name mono">{item.name}</span>
                  {item.description ? (
                    <span className="tools-row__description">{item.description}</span>
                  ) : null}
                </div>
                {tool?.risk ? (
                  <span className={riskChipClass(tool.risk)}>{tool.risk}</span>
                ) : null}
                {restricted ? (
                  <span className="tools-state" data-on="false">
                    <Icon name="lock" size={13} /> {t("permissions.restricted")}
                  </span>
                ) : tab === "tools" ? (
                  <button
                    type="button"
                    className="tools-toggle"
                    data-on={enabled}
                    aria-pressed={enabled}
                    aria-label={item.name + " · " + (enabled ? t("tools.enabled") : t("tools.disabled"))}
                    disabled={offline || !admin || toggle.isPending}
                    onClick={() => toggle.mutate({ name: item.name, enabled: !enabled })}
                    title={admin ? undefined : t("tools.adminOnly")}
                  >
                    <span className="tools-toggle__dot" aria-hidden="true" />
                    {enabled ? t("tools.enabled") : t("tools.disabled")}
                  </button>
                ) : (
                  <span className="tools-state" data-on={enabled}>
                    {enabled ? t("tools.enabled") : t("tools.disabled")}
                  </span>
                )}
              </div>
            );
          })}
        </div>
      )}

      {!admin ? (
        <div className="tools-footnote">
          <Icon name="lock" size={13} />
          <span>{t("tools.adminOnly")}</span>
        </div>
      ) : null}
    </Dialog>
  );
}
