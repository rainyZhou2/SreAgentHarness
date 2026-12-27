import { useEffect, useRef, useState } from "react";
import { bridge } from "../../bridge/bridge";
import type { DesktopError } from "../../bridge/errors";
import {
  extensionKinds,
  probeMCP,
  type Extension,
  type ExtensionTab,
  type RemoteTool,
} from "../../bridge/extensions";
import { Dialog } from "../../components/ui/Dialog";
import { ErrorMessage } from "../../components/ui/ErrorState";
import { useUiStore } from "../../state/uiStore";
import { addLabels, useRefreshExtensions } from "./Catalog";
import { formError, namePattern, readSpec, maxBytes } from "./extensionForm";
import { MCPTools, RiskSelect } from "./MCPTools";
import { useToolText } from "./labels";

function Headers({ names }: { names: string[] }) {
  const { text } = useToolText();
  const [rows, setRows] = useState(() => names.map((name, id) => ({ name, id })));
  const next = useRef(rows.length);
  return (
    <div className="ext-stack">
      <div className="ext-toolbar">
        <span className="field-label">{text("headers")}</span>
        <span className="note">{text("secretHint")}</span>
        <button
          type="button"
          className="btn btn-sm"
          onClick={() => setRows([...rows, { name: "", id: next.current++ }])}
        >
          {text("addHeader")}
        </button>
      </div>
      {rows.map(({ id, name }) => (
        <div className="ext-toolbar" key={id}>
          <input
            className="input"
            autoComplete="off"
            aria-label={text("header")}
            placeholder={text("header")}
            name="header"
            defaultValue={name}
            required
          />
          <input
            className="input"
            type="password"
            autoComplete="off"
            name="headerValue"
            aria-label={text("value")}
            placeholder={text(name ? "savedSecret" : "value")}
          />
          <button
            className="btn btn-sm"
            type="button"
            onClick={() => setRows(rows.filter((row) => row.id !== id))}
          >
            {text("remove")}
          </button>
        </div>
      ))}
    </div>
  );
}

function SkillFields({ item, name }: { item?: Extension; name: string }) {
  const { text, locale } = useToolText();
  const [instructions, setInstructions] = useState(item?.spec.instructions ?? "");
  const size = new TextEncoder().encode(instructions).length;
  const manual = item?.spec.mode === "manual";
  return (
    <>
      <label className="field">
        {text("when")}
        <input className="input" name="description" required defaultValue={item?.spec.description} />
      </label>
      <label className="field">
        {text("instructions")}
        <textarea
          className="textarea mono"
          rows={10}
          name="instructions"
          required
          value={instructions}
          aria-invalid={size > maxBytes}
          onChange={(event) => setInstructions(event.target.value)}
        />
      </label>
      <span className={size > maxBytes ? "form-error" : "note"}>
        {size.toLocaleString(locale)} / {maxBytes.toLocaleString(locale)} {text("bytes")}
      </span>
      <div className="ext-buttons">
        <label className="ext-check">
          <input type="radio" name="mode" value="always" defaultChecked={!manual} />
          {text("always")}
        </label>
        <label className="ext-check">
          <input type="radio" name="mode" value="manual" defaultChecked={manual} />
          {text("manual")} /{name || "name"}
        </label>
      </div>
    </>
  );
}

function WebFields({ item }: { item?: Extension }) {
  const { text } = useToolText();
  const spec = item?.spec;
  const [provider, setProvider] = useState(spec?.provider || "brave");
  return (
    <>
      <div className="ext-grid">
        <label className="field">
          {text("provider")}
          <select
            className="select"
            name="provider"
            value={provider}
            onChange={(event) => setProvider(event.target.value)}
          >
            {["brave", "tavily", "bing", "generic"].map((value) => (
              <option key={value} value={value}>
                {value}
              </option>
            ))}
          </select>
        </label>
        <label className="field">
          {text("maxResults")}
          <input
            className="input"
            name="max_results"
            type="number"
            required
            min={1}
            max={10}
            defaultValue={spec?.max_results || 5}
          />
        </label>
      </div>
      <label className="field">
        {text("endpoint")}
        <input
          className="input"
          type="url"
          name="endpoint"
          required={provider === "generic"}
          placeholder={provider === "generic" ? "https://search.internal/api" : text("providerDefault")}
          defaultValue={spec?.endpoint}
        />
      </label>
      <label className="field">
        {text("apiKey")}
        <input
          className="input"
          name="api_key"
          type="password"
          autoComplete="off"
          required={!item && provider !== "generic"}
          placeholder={spec?.api_key !== undefined ? text("savedSecret") : ""}
        />
      </label>
      <p className="note">{text("secretHint")}</p>
    </>
  );
}

const serviceSchema = { type: "object", properties: { service: { type: "string" } }, required: ["service"] };

function HTTPFields({ item }: { item?: Extension }) {
  const { text } = useToolText();
  const spec = item?.spec;
  const initialSchema = spec?.input_schema ?? (item ? undefined : serviceSchema);
  return (
    <>
      <label className="field">
        {text("description")}
        <input className="input" name="description" required defaultValue={spec?.description} />
      </label>
      <div className="ext-grid">
        <label className="field">
          {text("method")}
          <select className="select" name="method" defaultValue={spec?.method || "POST"}>
            <option>POST</option>
            <option>GET</option>
          </select>
        </label>
        <label className="field">
          {text("risk")}
          <RiskSelect value={spec?.risk || "R0"} />
        </label>
      </div>
      <p className="note">{text("readOnly")}</p>
      <label className="field">
        {text("endpoint")}
        <input className="input" type="url" required name="url" defaultValue={spec?.url} spellCheck={false} />
      </label>
      <Headers names={spec?.headers ?? []} />
      <label className="field">
        {text("schema")}
        <textarea
          className="textarea mono"
          rows={6}
          name="input_schema"
          spellCheck={false}
          defaultValue={initialSchema ? JSON.stringify(initialSchema, null, 2) : ""}
        />
      </label>
      <div className="ext-grid">
        <label className="field">
          {text("target")}
          <input className="input" name="target_arg" defaultValue={spec?.target_arg} placeholder="service" />
        </label>
        <label className="field">
          {text("timeout")}
          <input className="input" name="timeout" defaultValue={spec?.timeout} placeholder="15s" />
        </label>
      </div>
    </>
  );
}

function ServerFields({ item }: { item?: Extension }) {
  const { text } = useToolText();
  const spec = item?.spec;
  return (
    <>
      <label className="field">
        {text("serverUrl")}
        <input
          className="input"
          name="url"
          type="url"
          defaultValue={spec?.url}
          spellCheck={false}
          placeholder="https://server.example/mcp"
        />
      </label>
      <Headers names={spec?.headers ?? []} />
      <details open={!!spec?.command}>
        <summary>{text("advanced")}</summary>
        <div className="ext-grid">
          <label className="field">
            {text("command")}
            <input className="input" name="command" defaultValue={spec?.command} />
          </label>
          <label className="field">
            {text("arguments")}
            <input className="input" name="args" defaultValue={spec?.args?.join(" ")} />
          </label>
          <label className="field">
            {text("callTimeout")}
            <input
              className="input"
              name="call_timeout"
              defaultValue={spec?.call_timeout}
              placeholder="30s"
            />
          </label>
        </div>
      </details>
    </>
  );
}

export function ExtensionEditor({
  tab,
  item,
  canEdit,
  onClose,
}: {
  tab: ExtensionTab;
  item?: Extension;
  canEdit: boolean;
  onClose: () => void;
}) {
  const { t, text } = useToolText();
  const refresh = useRefreshExtensions();
  const showNotice = useUiStore((state) => state.showNotice);
  const form = useRef<HTMLFormElement>(null);
  const [name, setName] = useState(item?.name ?? (tab === "web" ? "search" : ""));
  const [busy, setBusy] = useState<"probe" | "save" | "delete">();
  const [error, setError] = useState<DesktopError>();
  const [confirm, setConfirm] = useState(false);
  const [allow, setAllow] = useState(() => new Map(Object.entries(item?.spec.allow ?? {})));
  const [tools, setTools] = useState<RemoteTool[]>();
  const writable = canEdit && (!item || !!item.version);
  const kind = extensionKinds[tab];
  const initialProbe = useRef(false);

  async function execute(action: "save" | "delete" | "probe", stored = false) {
    if (!writable || busy || !form.current) return;
    const data = new FormData(form.current);
    setError(undefined);
    setBusy(action);
    try {
      const id = item?.name ?? name.trim();
      if (!namePattern.test(id)) throw new Error(text("nameHint"));
      if (action === "delete") {
        if (!item || !confirm) return;
        await bridge.deleteExtension(kind, item.name);
      } else if (action === "probe") {
        const spec = stored ? null : readSpec(tab, data, item, allow, text, true);
        setTools(await probeMCP(id, spec));
        return;
      } else {
        const spec = readSpec(tab, data, item, allow, text);
        await bridge.putExtension(kind, id, spec, data.has("enabled"), item?.version ?? 0);
      }
      showNotice(text(action === "delete" ? "deleted" : "saved") + " · " + id);
      await refresh();
      onClose();
    } catch (cause) {
      const failure = formError(cause, data);
      setError(failure);
      if (failure.kind === "conflict") void refresh();
    } finally {
      setBusy(undefined);
    }
  }

  useEffect(() => {
    if (tab === "mcp" && item && writable && !initialProbe.current) {
      initialProbe.current = true;
      void execute("probe", true);
    }
  }, [tab, item, writable]);

  const title = item
    ? (tab === "skills" ? t("tools.tabSkills") : text(tab)) + " · " + name
    : text(addLabels[tab]);
  return (
    <Dialog title={title} wide busy={!!busy && busy !== "probe"} onClose={onClose} className="ext-editor">
      <form
        ref={form}
        autoComplete="off"
        onSubmit={(event) => {
          event.preventDefault();
          if (!confirm) void execute("save");
        }}
      >
        <fieldset className="ext-stack" disabled={!writable || !!busy || confirm}>
          <label className="field">
            {text("name")}
            <input
              className="input"
              required
              maxLength={48}
              name="name"
              value={name}
              disabled={!!item}
              spellCheck={false}
              placeholder={
                tab === "skills"
                  ? "db-triage"
                  : tab === "mcp"
                    ? "grafana"
                    : tab === "http"
                      ? "deploy_history"
                      : "search"
              }
              onChange={(event) => setName(event.target.value)}
            />
          </label>
          {tab !== "skills" && (
            <p className="note mono">
              {tab}.{name || "name"}
              {tab === "mcp" ? ".<tool>" : ""}
            </p>
          )}
          {tab === "skills" && <SkillFields item={item} name={name} />}
          {tab === "web" && <WebFields item={item} />}
          {tab === "http" && <HTTPFields item={item} />}
          {tab === "mcp" && (
            <>
              <ServerFields item={item} />
              <MCPTools
                tools={tools}
                allow={allow}
                onChange={setAllow}
                probing={busy === "probe"}
                onProbe={() => void execute("probe")}
              />
            </>
          )}
          <label className="ext-check">
            <input type="checkbox" name="enabled" defaultChecked={item?.enabled ?? true} />
            {t("tools.enabled")}
          </label>
        </fieldset>
        <footer className="ext-actions">
          {error && <ErrorMessage error={error} />}
          {confirm ? (
            <>
              <p>{text("deletion")}</p>
              <div className="ext-buttons">
                <button className="btn" disabled={!!busy} type="button" onClick={() => setConfirm(false)}>
                  {t("common.cancel")}
                </button>
                <button
                  className="btn btn-danger"
                  disabled={!writable || !!busy}
                  type="button"
                  onClick={() => void execute("delete")}
                >
                  {text("confirmDelete")}
                </button>
              </div>
            </>
          ) : (
            <div className="ext-toolbar">
              {item && (
                <button
                  className="btn btn-danger"
                  disabled={!writable || !!busy}
                  type="button"
                  onClick={() => {
                    setError(undefined);
                    setConfirm(true);
                  }}
                >
                  {text("delete")}
                </button>
              )}
              <div className="ext-buttons">
                <button className="btn" type="button" disabled={!!busy && busy !== "probe"} onClick={onClose}>
                  {t("common.cancel")}
                </button>
                <button className="btn btn-primary" type="submit" disabled={!writable || !!busy}>
                  {t("common.save")}
                </button>
              </div>
            </div>
          )}
        </footer>
      </form>
    </Dialog>
  );
}
