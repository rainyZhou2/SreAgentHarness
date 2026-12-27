import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { toDesktopError } from "../../bridge/errors";
import {
  changeRelation,
  loadGraph,
  type GraphData,
  type GraphEdge,
  type GraphLocation,
} from "../../bridge/extensions";
import { ErrorMessage, ErrorState } from "../../components/ui/ErrorState";
import { StatePanel } from "../../components/ui/StatePanel";
import { useUiStore } from "../../state/uiStore";
import { useConnection } from "../connect/ConnectionContext";
import { GraphDiagram } from "./GraphDiagram";
import { useToolText } from "./labels";
import type { ToolsTab } from "./SkillsToolsDialog";

const filters = {
  all: [],
  capabilities: ["tool", "skill", "mcp_server", "plugin"],
  memory: ["memory"],
  services: ["service", "incident"],
  runs: ["run", "step", "thought", "shard"],
};
type Filter = keyof typeof filters;
const relations = [
  "related_to",
  "provides",
  "belongs_to",
  "depends_on",
  "alternative_to",
  "composes",
  "precedes",
];
type OpenTab = (tab: ToolsTab, query?: string) => void;

export function CapabilityGraph({ initial, onOpen }: { initial: GraphLocation; onOpen: OpenTab }) {
  const { scope, offline } = useConnection();
  const { text, t, nodeKind } = useToolText();
  const [search, setSearch] = useState(initial.search ?? "");
  const [draft, setDraft] = useState(search);
  const [focus, setFocus] = useState(initial.focus ?? "");
  const [filter, setFilter] = useState<Filter>("all");
  const query = useQuery({
    queryKey: ["graph", scope, focus || { search, filter }],
    queryFn: () => loadGraph({ focus, search }, filters[filter]),
    staleTime: 0,
    retry: false,
  });
  function submit(next: Filter) {
    const q = draft.trim();
    if (!focus && q === search && filter === next) void query.refetch();
    setSearch(q);
    setFilter(next);
    setFocus("");
  }
  return (
    <>
      <form
        className="ext-stack"
        onSubmit={(event) => {
          event.preventDefault();
          submit(filter);
        }}
      >
        <div className="ext-toolbar">
          <input
            className="input"
            type="search"
            maxLength={512}
            aria-label={text("searchGraph")}
            placeholder={text("searchGraph")}
            value={draft}
            onChange={(event) => setDraft(event.target.value)}
            autoComplete="off"
          />
          <button type="submit" className="btn btn-primary" disabled={offline}>
            {text("search")}
          </button>
          <button
            type="button"
            className="btn"
            disabled={offline || query.isFetching}
            onClick={() => void query.refetch()}
          >
            {t("common.refresh")}
          </button>
        </div>
        <div className="ext-toolbar">
          <div className="ext-buttons">
            {(Object.keys(filters) as Filter[]).map((key) => (
              <button
                type="button"
                className="btn btn-sm"
                key={key}
                aria-pressed={filter === key}
                onClick={() => submit(key)}
              >
                {text(key)}
              </button>
            ))}
          </div>
          {focus && (
            <button
              type="button"
              className="btn btn-sm"
              onClick={() => {
                setDraft(search);
                setFocus("");
              }}
            >
              ‹ {text("back")}
            </button>
          )}
        </div>
      </form>
      <div className="ext-scroll" key={focus} aria-busy={query.isFetching}>
        {query.data?.refreshError && (
          <p className="form-error" role="alert">
            {text("refreshFailed")} {query.data.refreshError.message}
          </p>
        )}
        {query.isPending ? (
          <StatePanel compact tone="loading" title={t("common.loading")} />
        ) : query.isError ? (
          <ErrorState compact error={toDesktopError(query.error)} onRetry={() => void query.refetch()} />
        ) : !query.data.nodes.length ? (
          <StatePanel compact tone="empty" title={text("noMatches")} body={text("graphHint")} />
        ) : focus ? (
          <Neighborhood data={query.data} focus={focus} onFocus={setFocus} onOpen={onOpen} />
        ) : (
          query.data.nodes.map((node) => (
            <button type="button" key={node.ref} className="ext-result" onClick={() => setFocus(node.ref)}>
              <span className="chip">{nodeKind(node.kind)}</span>
              <strong>{node.label || node.ref}</strong>
              <span className="mono">{node.ref}</span>
            </button>
          ))
        )}
      </div>
    </>
  );
}

function openTarget(ref: string): { tab: ToolsTab; query?: string } | undefined {
  const name = ref.split("/").pop()?.split("@")[0];
  if (ref.startsWith("skill:")) return { tab: "skills", query: name };
  if (ref.startsWith("mcp-server:")) return { tab: "mcp", query: name };
  if (ref.startsWith("plugin:")) return { tab: "plugins" };
  if (ref.startsWith("tool:")) return { tab: "tools", query: ref.slice(5).split("@")[0] };
}

function Neighborhood({
  data,
  focus,
  onFocus,
  onOpen,
}: {
  data: GraphData;
  focus: string;
  onFocus: (ref: string) => void;
  onOpen: OpenTab;
}) {
  const { text, t, nodeKind } = useToolText();
  const { scope, whoami, offline, mode } = useConnection();
  const admin = !!whoami?.roles?.includes("admin");
  const client = useQueryClient();
  const showNotice = useUiStore((state) => state.showNotice);
  const [adding, setAdding] = useState(false);
  const [target, setTarget] = useState("");
  const change = useMutation({
    mutationFn: ({ edge, action }: { edge: GraphEdge; action: "add" | "remove" }) =>
      changeRelation(edge, action),
    onSuccess: async (_, { action }) => {
      showNotice(text(action === "add" ? "relationAdded" : "relationRemoved"));
      setAdding(false);
      setTarget("");
      await client.invalidateQueries({ queryKey: ["graph", scope] });
    },
  });
  const byRef = new Map(data.nodes.map((node) => [node.ref, node]));
  const current = byRef.get(focus);
  if (!current) return <StatePanel compact tone="warning" title={text("focusMissing")} />;
  const destination = openTarget(current.ref);
  const attrs = Object.entries(current.attrs ?? {}).filter(([, value]) => value != null && value !== "");
  const edges = new Map<string, GraphEdge>();
  for (const edge of data.edges) {
    if (edge.src !== current.ref && edge.dst !== current.ref) continue;
    const id = JSON.stringify([edge.src, edge.dst, edge.relation]);
    if (!edges.has(id) || edge.source === "declared") edges.set(id, edge);
  }
  const disabled = offline || change.isPending;
  return (
    <div className="ext-graph">
      <GraphDiagram data={data} focus={current.ref} onFocus={onFocus} />
      <section className="ext-stack">
        <div>
          <span className="field-label">{nodeKind(current.kind)}</span>
          <h3>{current.label || current.ref}</h3>
          <span className="mono">{current.ref}</span>
        </div>
        {destination && (destination.tab !== "plugins" || (mode === "remote" && admin)) && (
          <button
            className="btn btn-sm"
            type="button"
            onClick={() => onOpen(destination.tab, destination.query)}
          >
            {text("openExtension")}
          </button>
        )}
        {!!attrs.length && (
          <dl className="ext-attrs">
            {attrs.map(([key, value]) => (
              <div key={key}>
                <dt className="note">{key}</dt>
                <dd className="mono">{typeof value === "object" ? JSON.stringify(value) : String(value)}</dd>
              </div>
            ))}
          </dl>
        )}
        <div className="ext-toolbar">
          <strong>{text("related")}</strong>
          {admin && !adding && (
            <button className="btn btn-sm" type="button" disabled={disabled} onClick={() => setAdding(true)}>
              {text("declare")}
            </button>
          )}
        </div>
        {change.isError && <ErrorMessage error={toDesktopError(change.error)} />}
        {admin && adding && (
          <form
            className="ext-stack"
            onSubmit={(event) => {
              event.preventDefault();
              if (disabled || !target.trim() || target.trim() === current.ref) return;
              const relation = String(new FormData(event.currentTarget).get("relation"));
              change.mutate({ action: "add", edge: { src: current.ref, dst: target.trim(), relation } });
            }}
          >
            <select className="select" aria-label={text("relation")} name="relation" disabled={disabled}>
              {relations.map((value) => (
                <option key={value}>{value}</option>
              ))}
            </select>
            <input
              className="input"
              aria-label={text("targetRef")}
              placeholder={text("targetRef")}
              required
              maxLength={1024}
              value={target}
              disabled={disabled}
              onChange={(event) => setTarget(event.target.value)}
            />
            <div className="ext-buttons">
              <button
                type="button"
                className="btn btn-sm"
                onClick={() => {
                  setTarget("");
                  setAdding(false);
                  change.reset();
                }}
                disabled={change.isPending}
              >
                {t("common.cancel")}
              </button>
              <button
                type="submit"
                className="btn btn-sm btn-primary"
                disabled={disabled || !target.trim() || target.trim() === current.ref}
              >
                {text("addRelation")}
              </button>
            </div>
          </form>
        )}
        {!edges.size && <p className="note">{text("noRelated")}</p>}
        {[...edges].map(([id, edge]) => {
          const outgoing = edge.src === current.ref;
          const other = outgoing ? edge.dst : edge.src;
          return (
            <div key={id} className="ext-toolbar">
              <button
                type="button"
                className="ext-open tools-row__main"
                onClick={() => onFocus(other)}
                title={other}
              >
                <span className="note">
                  {outgoing ? "→" : "←"} {edge.relation}
                </span>
                <span>{byRef.get(other)?.label || other}</span>
              </button>
              {admin && edge.source === "declared" && (
                <button
                  className="btn btn-sm"
                  type="button"
                  disabled={disabled || adding}
                  onClick={() => change.mutate({ action: "remove", edge })}
                  aria-label={text("removeRelation") + " · " + other}
                >
                  {text("remove")}
                </button>
              )}
            </div>
          );
        })}
      </section>
    </div>
  );
}
