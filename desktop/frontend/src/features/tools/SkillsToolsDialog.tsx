import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";

import { bridge } from "../../bridge/bridge";
import { toDesktopError } from "../../bridge/errors";
import { parseExtensions, type Extension, type ExtensionTab, type GraphLocation } from "../../bridge/extensions";
import type { ToolInfo } from "../../bridge/types";
import { useToolCatalog } from "../../hooks/useToolCatalog";
import { Dialog } from "../../components/ui/Dialog";
import { ErrorMessage, ErrorState } from "../../components/ui/ErrorState";
import { Icon } from "../../components/ui/Icon";
import { StatePanel } from "../../components/ui/StatePanel";
import { qk } from "../../lib/queryKeys";
import { useUiStore } from "../../state/uiStore";
import { useConnection } from "../connect/ConnectionContext";
import { ExtensionList, Gallery, Plugins } from "./Catalog";
import { ExtensionEditor } from "./ExtensionEditor";
import { CapabilityGraph } from "./CapabilityGraph";
import { useToolText } from "./labels";
import "./SkillsToolsDialog.css";

export type ToolsTab = ExtensionTab | "tools" | "gallery" | "plugins" | "graph";

export function SkillsToolsDialog({
  initialGraphRef,
  initialTab,
}: {
  initialGraphRef?: string;
  initialTab?: ToolsTab;
}) {
  const { scope } = useConnection();
  return (
    <Workspace
      key={JSON.stringify([scope, initialGraphRef, initialTab])}
      initialTab={initialGraphRef ? "graph" : (initialTab ?? "tools")}
      initialGraphRef={initialGraphRef}
    />
  );
}

function Workspace({ initialTab, initialGraphRef }: { initialTab: ToolsTab; initialGraphRef?: string }) {
  const { text, t } = useToolText();
  const { scope, whoami, offline, mode } = useConnection();
  const close = useUiStore((state) => state.closeTools);
  const [tab, setTab] = useState<ToolsTab>(initialTab === "plugins" && mode === "local" ? "tools" : initialTab);
  const [search, setSearch] = useState("");
  const [editor, setEditor] = useState<{ tab: ExtensionTab; item?: Extension }>();
  const [location, setLocation] = useState<GraphLocation>({ focus: initialGraphRef });
  const admin = whoami?.roles?.includes("admin") ?? false;
  const canEdit = admin && !offline;
  const tools = useToolCatalog(scope);
  const extensions = useQuery({
    queryKey: qk.extensions(scope),
    queryFn: () => bridge.extensions(),
    select: parseExtensions,
    staleTime: 15_000,
  });
  const tabs: ToolsTab[] = ["tools", "skills", "gallery", "mcp", "http", "web", "graph"];
  if (mode === "remote") tabs.push("plugins");

  function select(next: ToolsTab, query = "") {
    setTab(next);
    setSearch(query);
  }
  function graph(next: GraphLocation) {
    setLocation(next);
    select("graph");
  }

  function body() {
    const needle = search.trim().toLowerCase();
    if (tab === "graph") {
      return <CapabilityGraph initial={location} onOpen={select} />;
    }
    if (tab === "plugins") {
      return <Plugins onGraph={graph} />;
    }
    if (tab === "tools") {
      if (tools.isError)
        return <ErrorState compact error={toDesktopError(tools.error)} onRetry={() => void tools.refetch()} />;
      if (tools.isPending) return <StatePanel tone="loading" title={t("common.loading")} compact />;
      const filtered = tools.data.tools.filter((tool) =>
        [tool.name, tool.description, tool.source].join(" ").toLowerCase().includes(needle),
      );
      return (
        <>
          <div className="note">
            {text("profile")} <strong className="mono">{tools.data.profile || "—"}</strong> · {text("profileHint")}
          </div>
          <ToolList tools={filtered} canEdit={canEdit} />
        </>
      );
    }
    if (tab === "gallery")
      return (
        <>
          {extensions.isError && (
            <ErrorState
              compact
              error={toDesktopError(extensions.error)}
              onRetry={() => void extensions.refetch()}
            />
          )}
          <Gallery
            skills={extensions.data?.skills ?? []}
            needle={needle}
            canEdit={canEdit && extensions.isSuccess}
            onOpen={(item) => setEditor({ tab: "skills", item })}
          />
        </>
      );
    if (extensions.isError)
      return (
        <ErrorState compact error={toDesktopError(extensions.error)} onRetry={() => void extensions.refetch()} />
      );
    if (extensions.isPending) return <StatePanel tone="loading" title={t("common.loading")} compact />;
    return (
      <ExtensionList
        tab={tab}
        items={extensions.data[tab]}
        needle={needle}
        canEdit={canEdit}
        onEdit={(item) => setEditor({ tab, item })}
        onGraph={graph}
      />
    );
  }

  const searchLabel =
    tab === "gallery"
      ? text("searchSkills")
      : tab === "tools" || tab === "skills"
        ? t("tools.search")
        : text("searchExtensions");
  return (
    <Dialog icon="sparkles" title={t("tools.title")} onClose={close} wide className="dialog--tools">
      <div className="tools-toolbar">
        <div className="tools-tabs" role="tablist" aria-label={t("tools.title")}>
          {tabs.map((id) => {
            const count =
              id === "tools"
                ? tools.data?.tools.length
                : id === "gallery" || id === "plugins" || id === "graph"
                  ? undefined
                  : extensions.data?.[id].length;
            const label = id === "tools" ? t("tools.tabTools") : id === "skills" ? t("tools.tabSkills") : text(id);
            return (
              <button type="button" key={id} role="tab" aria-selected={tab === id} onClick={() => select(id)}>
                {label}
                {count !== undefined && <span>{count}</span>}
              </button>
            );
          })}
        </div>
        {tab !== "graph" && tab !== "plugins" && (
          <div className="tools-controls">
            <div className="tools-search">
              <Icon name="search" size={15} className="tools-search__icon" />
              <input
                className="input"
                value={search}
                onChange={(event) => setSearch(event.target.value)}
                placeholder={searchLabel}
                aria-label={searchLabel}
              />
              {search && (
                <button
                  type="button"
                  className="tools-search__clear"
                  onClick={() => setSearch("")}
                  aria-label={t("sidebar.clearSearch")}
                >
                  <Icon name="close" size={13} />
                </button>
              )}
            </div>
            <button
              type="button"
              className="btn"
              disabled={offline || (tab === "tools" ? tools.isFetching : extensions.isFetching)}
              onClick={() => void (tab === "tools" ? tools : extensions).refetch()}
            >
              {t("common.refresh")}
            </button>
          </div>
        )}
      </div>
      {body()}
      {!admin && tab !== "plugins" && (
        <div className="tools-footnote">
          <Icon name="lock" size={13} />
          {t("tools.adminOnly")}
        </div>
      )}
      {editor && (
        <ExtensionEditor
          tab={editor.tab}
          item={editor.item}
          canEdit={canEdit}
          onClose={() => setEditor(undefined)}
        />
      )}
    </Dialog>
  );
}

function ToolList({ tools, canEdit }: { tools: ToolInfo[]; canEdit: boolean }) {
  const { t, text } = useToolText();
  const { scope } = useConnection();
  const queryClient = useQueryClient();
  const showNotice = useUiStore((state) => state.showNotice);
  const toggle = useMutation({
    mutationFn: ({ name, enabled }: { name: string; enabled: boolean }) => bridge.setToolEnabled(name, enabled),
    onSuccess: (_, { name, enabled }) => {
      showNotice(t(enabled ? "tools.enabled" : "tools.disabled") + " · " + name);
      return queryClient.invalidateQueries({ queryKey: qk.tools(scope) });
    },
  });
  if (!tools.length)
    return (
      <div className="tools-empty">
        <StatePanel tone="empty" icon="sparkles" title={t("tools.empty")} />
      </div>
    );
  return (
    <>
      {toggle.isError && <ErrorMessage error={toDesktopError(toggle.error)} />}
      <div className="tools-list">
        {tools.map((item) => (
          <div className="tools-row" key={item.name} data-enabled={item.enabled}>
            <span className="tools-row__icon" aria-hidden="true">
              <Icon name="sliders" size={15} />
            </span>
            <div className="tools-row__main">
              <span className="tools-row__name mono">{item.name}</span>
              {item.description && <span className="tools-row__description">{item.description}</span>}
              <span className="tools-row__description">
                {[!item.source || item.source === "native" ? text("builtin") : item.source, item.trust]
                  .filter(Boolean)
                  .join(" · ")}
              </span>
            </div>
            {item.risk && (
              <span className="chip tools-risk" data-risk={item.risk}>
                {item.risk}
              </span>
            )}
            {item.allowed_by_profile === false ? (
              <span className="tools-state" data-on="false">
                <Icon name="lock" size={13} /> {t("permissions.restricted")}
              </span>
            ) : (
              <button
                type="button"
                className="tools-toggle"
                data-on={item.enabled}
                aria-pressed={item.enabled}
                aria-label={item.name + " · " + (item.enabled ? t("tools.enabled") : t("tools.disabled"))}
                disabled={!canEdit || toggle.isPending}
                onClick={() => toggle.mutate({ name: item.name, enabled: !item.enabled })}
              >
                <span className="tools-toggle__dot" aria-hidden="true" />
                {item.enabled ? t("tools.enabled") : t("tools.disabled")}
              </button>
            )}
          </div>
        ))}
      </div>
    </>
  );
}
