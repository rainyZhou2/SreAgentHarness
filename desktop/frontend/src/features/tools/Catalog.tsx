import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { bridge } from "../../bridge/bridge";
import { toDesktopError } from "../../bridge/errors";
import {
  pluginInventory,
  type Extension,
  type ExtensionTab,
  type GraphLocation,
} from "../../bridge/extensions";
import { ErrorMessage, ErrorState } from "../../components/ui/ErrorState";
import { StatePanel } from "../../components/ui/StatePanel";
import { StatusBadge } from "../../components/ui/StatusBadge";
import { formatRelativeTime } from "../../lib/format";
import { qk } from "../../lib/queryKeys";
import { useUiStore } from "../../state/uiStore";
import { useConnection } from "../connect/ConnectionContext";
import { GALLERY, GALLERY_CATS } from "./gallery";
import { useToolText } from "./labels";

export const addLabels = { skills: "addSkill", mcp: "addMcp", http: "addHttp", web: "addWeb" } as const;
const hintLabels = { skills: "skillsHint", mcp: "mcpHint", http: "httpHint", web: "webHint" } as const;

function location(tab: ExtensionTab, item: Extension, tenant?: string): GraphLocation {
  if (tab === "mcp" && tenant && item.version)
    return { focus: `mcp-server:${tenant}/${item.name}@${item.version}` };
  if (tab === "http" || tab === "web") return { focus: `tool:${tab}.${item.name}@1` };
  return { search: item.name };
}

export function useRefreshExtensions() {
  const { scope } = useConnection();
  const client = useQueryClient();
  return () =>
    Promise.all([
      client.invalidateQueries({ queryKey: qk.extensions(scope) }),
      client.invalidateQueries({ queryKey: qk.tools(scope) }),
      client.invalidateQueries({ queryKey: ["graph", scope] }),
    ]);
}

export function ExtensionList({
  tab,
  items,
  needle,
  canEdit,
  onEdit,
  onGraph,
}: {
  tab: ExtensionTab;
  items: Extension[];
  needle: string;
  canEdit: boolean;
  onEdit: (item?: Extension) => void;
  onGraph: (location: GraphLocation) => void;
}) {
  const { whoami } = useConnection();
  const { t, text, locale } = useToolText();
  function summary(item: Extension) {
    const { spec, status, name } = item;
    switch (tab) {
      case "skills":
        return [spec.mode === "manual" ? "/" + name : text("always"), spec.description];
      case "mcp":
        return [
          spec.url || spec.command,
          Object.keys(spec.allow).length + " " + text("allowed"),
          status?.state === "ready" && (status.tools?.length ?? 0) + " " + text("loaded"),
          !!status?.missing?.length && text("missing") + " · " + status.missing.join(", "),
        ];
      case "http":
        return [(spec.method || "POST") + " " + spec.url, spec.risk, "http." + name, spec.description];
      case "web":
        return [spec.provider, spec.endpoint, "web." + name, (spec.max_results || 5) + " " + text("results")];
    }
  }
  const visible = items.filter((item) =>
    [item.name, ...summary(item)].join(" ").toLowerCase().includes(needle),
  );
  return (
    <>
      <div className="ext-toolbar">
        <p className="note">{text(hintLabels[tab])}</p>
        <button className="btn btn-primary" disabled={!canEdit} type="button" onClick={() => onEdit()}>
          {text(addLabels[tab])}
        </button>
      </div>
      <div className="tools-list">
        {!visible.length && <StatePanel tone="empty" compact title={text("noMatches")} />}
        {visible.map((item) => {
          const status = item.enabled ? (item.status?.state ?? "syncing") : "disabled";
          const label =
            status === "disabled"
              ? t("tools.disabled")
              : status === "ready" || status === "error" || status === "syncing"
                ? text(status)
                : status;
          return (
            <article className="tools-row" key={item.name}>
              <button type="button" className="tools-row__main ext-open" onClick={() => onEdit(item)}>
                <strong className="tools-row__name mono">{item.name}</strong>
                <span className="tools-row__description">{summary(item).filter(Boolean).join(" · ")}</span>
                <span className="tools-row__description">
                  {[
                    item.version && "v" + item.version,
                    item.updated_by,
                    formatRelativeTime(item.updated_at, locale),
                  ]
                    .filter(Boolean)
                    .join(" · ")}
                </span>
                {item.status?.error && <span className="form-error">{item.status.error}</span>}
              </button>
              <StatusBadge
                tone={status === "ready" ? "positive" : status === "error" ? "danger" : "neutral"}
                label={label}
              />
              <button
                type="button"
                className="btn btn-sm"
                onClick={() => onGraph(location(tab, item, whoami?.tenant))}
              >
                {text("viewGraph")}
              </button>
              <button type="button" className="btn btn-sm" onClick={() => onEdit(item)}>
                {canEdit ? text("edit") : t("common.open")}
              </button>
            </article>
          );
        })}
      </div>
    </>
  );
}

export function Gallery({
  skills,
  needle,
  canEdit,
  onOpen,
}: {
  skills: Extension[];
  needle: string;
  canEdit: boolean;
  onOpen: (item: Extension) => void;
}) {
  const { text, t, locale } = useToolText();
  const [category, setCategory] = useState<"all" | (typeof GALLERY_CATS)[number]>("all");
  const refresh = useRefreshExtensions();
  const showNotice = useUiStore((state) => state.showNotice);
  const install = useMutation({
    mutationFn: (item: (typeof GALLERY)[number]) => {
      const { desc, instructions } = item[locale];
      return bridge.putExtension(
        "skills",
        item.name,
        { description: desc, instructions, mode: "manual" },
        true,
        0,
      );
    },
    onSuccess: (_, item) => {
      showNotice(text("installed") + " · " + item[locale].title);
      return refresh();
    },
    onError: (cause) => {
      if (toDesktopError(cause).kind === "conflict") void refresh();
    },
  });
  const installed = new Map(skills.map((skill) => [skill.name, skill]));
  const visible = GALLERY.filter(
    (item) =>
      (category === "all" || category === item.cat) &&
      [item[locale].title, item[locale].desc, item.name, ...item.tags]
        .join(" ")
        .toLowerCase()
        .includes(needle),
  );
  return (
    <>
      <p className="note">{text("galleryHint")}</p>
      <div className="ext-buttons">
        {(["all", ...GALLERY_CATS] as const).map((cat) => (
          <button
            key={cat}
            className="btn btn-sm"
            type="button"
            aria-pressed={category === cat}
            onClick={() => setCategory(cat)}
          >
            {text(cat)}
          </button>
        ))}
      </div>
      {install.isError && <ErrorMessage error={toDesktopError(install.error)} />}
      <div className="ext-scroll">
        {!visible.length && <StatePanel compact tone="empty" title={text("noMatches")} />}
        <div className="ext-grid">
          {visible.map((item) => {
            const skill = installed.get(item.name);
            return (
              <article key={item.name} className="ext-card">
                <span className="field-label">{text(item.cat)}</span>
                <h3>{item[locale].title}</h3>
                <p className="note">{item[locale].desc}</p>
                <div className="ext-buttons">
                  {item.tags.map((tag) => (
                    <span key={tag} className="chip">
                      {tag}
                    </span>
                  ))}
                </div>
                <div className="ext-toolbar">
                  <span className="mono">/{item.name}</span>
                  {skill ? (
                    <div className="ext-buttons">
                      <StatusBadge tone="positive" label={text("installed")} />
                      <button type="button" className="btn btn-sm" onClick={() => onOpen(skill)}>
                        {t("common.open")}
                      </button>
                    </div>
                  ) : (
                    <button
                      type="button"
                      className="btn btn-sm"
                      disabled={!canEdit || install.isPending}
                      onClick={() => install.mutate(item)}
                    >
                      {text("add")}
                    </button>
                  )}
                </div>
              </article>
            );
          })}
        </div>
      </div>
    </>
  );
}

export function Plugins({ onGraph }: { onGraph: (location: GraphLocation) => void }) {
  const { text, t } = useToolText();
  const { scope, whoami, mode } = useConnection();
  const admin = mode === "remote" && !!whoami?.roles?.includes("admin");
  const inventory = useQuery({ queryKey: ["plugins", scope], queryFn: pluginInventory, enabled: admin });
  if (!admin) return <StatePanel tone="info" icon="lock" title={text("pluginAdmin")} />;
  if (inventory.isPending) return <StatePanel compact tone="loading" title={t("common.loading")} />;
  if (inventory.isError)
    return (
      <ErrorState compact error={toDesktopError(inventory.error)} onRetry={() => void inventory.refetch()} />
    );
  const { kinds, compiled, active, tools } = inventory.data;
  return (
    <div className="ext-scroll">
      {!kinds.length && !tools.length && <StatePanel tone="empty" title={text("noMatches")} />}
      {kinds.map((kind) => (
        <section className="ext-section" key={kind.name}>
          <h3>
            {kind.name}
            {kind.multi && " · " + text("multiple")}
          </h3>
          {kind.doc && <p className="note">{kind.doc}</p>}
          <div className="ext-grid">
            {compiled
              .filter((plugin) => plugin.kind === kind.name)
              .map((plugin) => {
                const instances = active.filter(
                  (entry) => entry.kind === kind.name && entry.name === plugin.name,
                );
                return (
                  <article key={plugin.name} className="ext-card">
                    <div className="ext-toolbar">
                      <strong className="mono">
                        {plugin.name} {plugin.version}
                      </strong>
                      <StatusBadge
                        tone={instances.length ? "positive" : "neutral"}
                        label={instances.length ? text("active") : text("available")}
                      />
                    </div>
                    <p className="note">{plugin.description || plugin.doc}</p>
                    {instances.map((entry) => {
                      const name = entry.instance || entry.name;
                      return (
                        <div className="ext-toolbar" key={name}>
                          <span className="mono">{[name, entry.state].filter(Boolean).join(" · ")}</span>
                          <button
                            type="button"
                            className="btn btn-sm"
                            onClick={() => onGraph({ focus: "plugin:" + entry.kind + "/" + name })}
                          >
                            {text("viewGraph")}
                          </button>
                        </div>
                      );
                    })}
                  </article>
                );
              })}
          </div>
        </section>
      ))}
      {!!tools.length && (
        <section className="ext-section">
          <h3>{text("registered")}</h3>
          <div className="ext-buttons">
            {tools.map((name) => (
              <span key={name} className="chip mono">
                {name}
              </span>
            ))}
          </div>
        </section>
      )}
    </div>
  );
}
