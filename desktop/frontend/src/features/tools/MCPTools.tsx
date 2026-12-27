import { useState } from "react";
import type { RemoteTool, ToolPolicy } from "../../bridge/extensions";
import { useToolText } from "./labels";

export function RiskSelect({
  value,
  onSelect,
}: {
  value: ToolPolicy["risk"];
  onSelect?: (risk: ToolPolicy["risk"]) => void;
}) {
  const { text } = useToolText();
  return (
    <select
      className="select"
      aria-label={text("risk")}
      name={onSelect ? undefined : "risk"}
      defaultValue={onSelect ? undefined : value}
      value={onSelect ? value : undefined}
      onChange={(event) => onSelect?.(event.target.value as ToolPolicy["risk"])}
    >
      {(["R0", "R1", "R2", "R3"] as const).map((risk) => (
        <option key={risk} value={risk}>
          {risk} · {text(risk)}
        </option>
      ))}
    </select>
  );
}

export function MCPTools({
  tools,
  allow,
  onChange,
  onProbe,
  probing,
}: {
  tools?: RemoteTool[];
  allow: Map<string, ToolPolicy>;
  onChange: (next: Map<string, ToolPolicy>) => void;
  onProbe: () => void;
  probing: boolean;
}) {
  const { text } = useToolText();
  const [query, setQuery] = useState("");
  const [stored] = useState(allow);
  const remote = new Map(tools?.map((tool) => [tool.name, tool]));
  const rows = new Map(remote);
  for (const name of new Set([...stored.keys(), ...allow.keys()]))
    if (!rows.has(name)) rows.set(name, { name });
  const visible = [...rows.values()].filter((tool) =>
    [tool.name, tool.description].join(" ").toLowerCase().includes(query.trim().toLowerCase()),
  );
  function select(items: RemoteTool[], active: boolean) {
    const next = new Map(allow);
    for (const item of items) {
      if (!active) next.delete(item.name);
      else if (!next.has(item.name))
        next.set(
          item.name,
          stored.get(item.name) ?? { risk: item.read_only_hint && !item.destructive_hint ? "R0" : "R2" },
        );
    }
    onChange(next);
  }
  return (
    <>
      <div className="ext-toolbar">
        <button className="btn" type="button" disabled={probing} onClick={onProbe}>
          {probing ? text("connecting") : tools ? text("reconnect") : text("connect")}
        </button>
        <p className="note">{text("exposed")}</p>
      </div>
      {!!rows.size && (
        <div className="ext-toolbar">
          <input
            className="input"
            type="search"
            aria-label={text("searchTools")}
            placeholder={text("searchTools")}
            value={query}
            onChange={(event) => setQuery(event.target.value)}
          />
          <span className="note">
            {allow.size} / {rows.size} {text("selected")}
          </span>
          <button className="btn btn-sm" type="button" onClick={() => select(visible, true)}>
            {text("selectAll")}
          </button>
          <button className="btn btn-ghost btn-sm" type="button" onClick={() => select(visible, false)}>
            {text("clear")}
          </button>
        </div>
      )}
      {(tools || rows.size > 0) && (
        <div className="ext-remote">
          {!visible.length && <p className="note">{text("none")}</p>}
          {visible.map((tool) => {
            const policy = allow.get(tool.name);
            const props = Object.keys(tool.input_schema?.properties ?? {});
            if (policy?.target_arg && !props.includes(policy.target_arg)) props.push(policy.target_arg);
            const update = (change: Partial<ToolPolicy>) => {
              if (!policy) return;
              const next = { ...policy, ...change };
              if (!next.target_arg) delete next.target_arg;
              onChange(new Map(allow).set(tool.name, next));
            };
            return (
              <div className="ext-remote-row" key={tool.name}>
                <div>
                  <label className="ext-check mono">
                    <input
                      type="checkbox"
                      aria-label={tool.name}
                      checked={!!policy}
                      onChange={(event) => select([tool], event.target.checked)}
                    />
                    {tool.name}
                  </label>
                  {tools && !remote.has(tool.name) && <span className="form-error">{text("missing")}</span>}
                  {tool.read_only_hint && <span className="chip">{text("readOnlyHint")}</span>}
                  {tool.destructive_hint && <span className="form-error">{text("destructiveHint")}</span>}
                  {tool.description && (
                    <details>
                      <summary className="note">{text("description")}</summary>
                      <p className="note">{tool.description}</p>
                    </details>
                  )}
                </div>
                {policy && (
                  <div className="ext-grid">
                    <RiskSelect value={policy.risk} onSelect={(risk) => update({ risk })} />
                    {!!props.length && (
                      <select
                        className="select"
                        aria-label={text("target")}
                        value={policy.target_arg || ""}
                        onChange={(event) => update({ target_arg: event.target.value })}
                      >
                        <option value="">{text("noTarget")}</option>
                        {props.map((name) => (
                          <option key={name} value={name}>
                            {name}
                          </option>
                        ))}
                      </select>
                    )}
                  </div>
                )}
              </div>
            );
          })}
        </div>
      )}
    </>
  );
}
