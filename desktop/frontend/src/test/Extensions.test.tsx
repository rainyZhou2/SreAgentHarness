import { fireEvent, screen, waitFor, within } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import type { AppBridge } from "../bridge/types";
import { ConnectionContext, type ConnectionContextValue } from "../features/connect/ConnectionContext";
import { SkillsToolsDialog, type ToolsTab } from "../features/tools/SkillsToolsDialog";
import { installMockBridge } from "./bridge";
import { testSettings, testWhoami } from "./fixtures";
import { renderWithProviders } from "./render";

function open(
  tab: ToolsTab,
  api: Partial<AppBridge>,
  options: { viewer?: boolean; offline?: boolean; local?: boolean; ref?: string; locale?: "en" | "zh" } = {},
) {
  const connection: ConnectionContextValue = {
    settings: testSettings,
    whoami: { ...testWhoami, roles: options.viewer ? ["viewer"] : ["admin"] },
    mode: options.local ? "local" : "remote",
    offline: !!options.offline,
    scope: "test",
    lastSyncedAt: undefined,
    reconnect: async () => undefined,
    refreshHealth: vi.fn() as ConnectionContextValue["refreshHealth"],
  };
  installMockBridge(api);
  return renderWithProviders(
    <ConnectionContext.Provider value={connection}>
      <SkillsToolsDialog initialTab={tab} initialGraphRef={options.ref} />
    </ConnectionContext.Provider>,
    { locale: options.locale },
  );
}

function change(field: string | RegExp, value: string) {
  fireEvent.change(screen.getByLabelText(field), { target: { value } });
}
async function click(name: string | RegExp) {
  fireEvent.click(await screen.findByRole("button", { name }));
}

const server = {
  name: "ops",
  version: 3,
  enabled: true,
  spec: {
    url: "https://ops.example/mcp",
    headers: { Authorization: "" },
    allow: { read: { risk: "R1", trust: "T3", target_arg: "app" } },
  },
};

describe("Extension management", () => {
  it("installs the selected localized manual skill, refreshes, then edits using its current version", async () => {
    const put = vi.fn(async () => ({}));
    open(
      "gallery",
      {
        Extensions: async () => ({
          skills: put.mock.calls.length
            ? [
                {
                  name: "latency-triage",
                  version: 7,
                  enabled: true,
                  spec: { description: "延迟", instructions: "看 p99", mode: "manual" },
                },
              ]
            : [],
        }),
        PutExtension: put,
      },
      { locale: "zh" },
    );
    await click("诊断");
    change("搜索技能", "p99");
    await waitFor(() => expect(screen.getByRole("button", { name: "添加" })).toBeEnabled());
    await click("添加");
    await click("打开");
    expect(put).toHaveBeenCalledWith(
      "skills",
      "latency-triage",
      {
        description: expect.stringContaining("定位"),
        instructions: expect.stringContaining("时间窗口"),
        mode: "manual",
      },
      true,
      0,
    );
    change("指令（Markdown）", "检查上游服务。");
    fireEvent.click(screen.getByLabelText("每次运行都使用"));
    fireEvent.click(screen.getByLabelText("已启用"));
    await click("保存");
    expect(put).toHaveBeenLastCalledWith(
      "skills",
      "latency-triage",
      { description: "延迟", instructions: "检查上游服务。", mode: "always" },
      false,
      7,
    );
  });

  it("checks the UTF-8 byte budget before creating a skill", async () => {
    const put = vi.fn(async () => ({}));
    open("skills", { PutExtension: put });
    await click("New skill");
    change("Name", "triage");
    change("When to use it", "Escalation");
    change("Instructions (Markdown)", "查".repeat(5462));
    await click("Save");
    expect(await screen.findByRole("alert")).toHaveTextContent("16,384 UTF-8 bytes");
    expect(put).not.toHaveBeenCalled();
    const exact = "查".repeat(5461) + "a";
    change("Instructions (Markdown)", exact);
    await click("Save");
    expect(put).toHaveBeenCalledWith(
      "skills",
      "triage",
      { description: "Escalation", instructions: exact, mode: "always" },
      true,
      0,
    );
  });

  it("shows trust and profile restrictions without offering blocked tools for enablement", async () => {
    const toggle = vi.fn(async () => ({}));
    open("tools", {
      Tools: async () => ({
        profile: "ops",
        tools: [
          {
            name: "check",
            source: "mcp:team",
            trust: "T4",
            allowed_by_profile: true,
            enabled: true,
            risk: "R0",
          },
          { name: "mutate", allowed_by_profile: false, enabled: false, risk: "R2" },
        ],
      }),
      SetToolEnabled: toggle,
    });
    expect(await screen.findByText("mcp:team · T4")).toBeInTheDocument();
    expect(screen.getByText("mutate")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: /mutate/ })).toBeNull();
    await click("check · Enabled");
    await waitFor(() => expect(toggle).toHaveBeenCalledWith("check", false));
  });

  it("probes without granting access and saves the selected policy and target only", async () => {
    const probe = vi.fn(async () => ({
      tools: [
        {
          name: "check",
          read_only_hint: true,
          input_schema: { properties: { service: { type: "string" } } },
        },
        { name: "restart", destructive_hint: true },
      ],
    }));
    const put = vi.fn(async () => ({}));
    open("mcp", { ProbeMCP: probe, PutExtension: put });
    await click("Add MCP server");
    change("Name", "ops");
    change("Server URL (streamable HTTP)", "https://ops.example/mcp");
    await click("Save");
    expect(await screen.findByText(/Select at least/)).toBeInTheDocument();
    expect(put).not.toHaveBeenCalled();
    await click("Connect & list tools");
    expect(await screen.findByLabelText("check")).not.toBeChecked();
    expect(probe).toHaveBeenCalledWith("ops", { url: "https://ops.example/mcp", allow: {} });
    change("Search tools", "check");
    await click("Select all");
    expect(screen.getByLabelText("Risk")).toHaveValue("R0");
    change("Risk", "R2");
    change("Target argument", "service");
    await click("Save");
    expect(put).toHaveBeenCalledWith(
      "mcp-servers",
      "ops",
      {
        url: "https://ops.example/mcp",
        allow: { check: { risk: "R2", target_arg: "service" } },
      },
      true,
      0,
    );
  });

  it("retains stored MCP policies, headers and the original version after probe or save failures", async () => {
    const probe = vi.fn(async () => {
      throw new Error("502 probe failed");
    });
    const put = vi.fn(async () => {
      throw new Error("409 version conflict");
    });
    open("mcp", { Extensions: async () => ({ mcp_servers: [server] }), ProbeMCP: probe, PutExtension: put });
    await click("Edit");
    expect(await screen.findByText("502 probe failed")).toBeInTheDocument();
    expect(probe).toHaveBeenCalledWith("ops", null);
    await click("Clear");
    expect(screen.getByLabelText("read")).not.toBeChecked();
    await click("Select all");
    expect(screen.getByLabelText("Risk")).toHaveValue("R1");
    change("Call timeout", "12s");
    await click("Save");
    expect(await screen.findByText("409 version conflict")).toBeInTheDocument();
    expect(screen.getByLabelText("Call timeout")).toHaveValue("12s");
    expect(put).toHaveBeenCalledOnce();
    expect(put).toHaveBeenCalledWith("mcp-servers", "ops", { ...server.spec, call_timeout: "12s" }, true, 3);
  });

  it("validates HTTP GET and JSON Schema and preserves write-only headers and server options", async () => {
    const spec = {
      description: "Deploy history",
      url: "https://ops.example/history",
      method: "POST",
      risk: "R1",
      headers: { "X-Key": "masked" },
      trust: "T2",
      max_output_bytes: 512,
      input_schema: { type: "object" },
    };
    const put = vi.fn(async () => ({}));
    open("http", {
      Extensions: async () => ({ http_tools: [{ name: "history", version: 5, enabled: true, spec }] }),
      PutExtension: put,
    });
    await click("Edit");
    expect(screen.getByLabelText("Value")).toHaveValue("");
    change("Method", "GET");
    await click("Save");
    expect(await screen.findByRole("alert")).toHaveTextContent("GET tools must be read-only");
    change("Risk", "R0");
    change("Input schema (JSON Schema)", "[");
    await click("Save");
    expect(await screen.findByRole("alert")).toHaveTextContent("valid JSON Schema");
    expect(put).not.toHaveBeenCalled();
    change("Input schema (JSON Schema)", '{"type":"object"}');
    await click("Save");
    expect(put).toHaveBeenCalledWith(
      "http-tools",
      "history",
      { ...spec, method: "GET", risk: "R0", headers: { "X-Key": "" } },
      true,
      5,
    );
  });

  it("keeps a saved web key private and requires an explicit delete confirmation", async () => {
    const put = vi.fn(async () => ({}));
    const del = vi.fn(async () => undefined);
    const web = {
      name: "search",
      enabled: true,
      version: 4,
      spec: { provider: "brave", api_key: "masked", max_results: 5, timeout: "6s" },
    };
    open("web", { Extensions: async () => ({ web_tools: [web] }), PutExtension: put, DeleteExtension: del });
    await click("Edit");
    expect(screen.getByLabelText("API key")).toHaveValue("");
    change("Max results", "8");
    await click("Save");
    expect(put).toHaveBeenCalledWith(
      "web-tools",
      "search",
      { provider: "brave", max_results: 8, timeout: "6s" },
      true,
      4,
    );
    await waitFor(() => expect(screen.getAllByRole("dialog")).toHaveLength(1));
    await click("Edit");
    await click("Delete");
    expect(del).not.toHaveBeenCalled();
    await click("Confirm deletion");
    expect(del).toHaveBeenCalledWith("web-tools", "search");
  });

  it("redacts an entered secret in a failed request without clearing the field", async () => {
    open("web", {
      PutExtension: async () => {
        throw new Error("422 rejected abc-def");
      },
    });
    await click("Add search backend");
    change("API key", "abc-def");
    await click("Save");
    expect(await screen.findByRole("alert")).not.toHaveTextContent("abc-def");
    expect(screen.getByLabelText("API key")).toHaveValue("abc-def");
  });

  it.each([{ viewer: true }, { offline: true }])(
    "disables probe and writes in read-only mode %o",
    async (options) => {
      const probe = vi.fn(async () => ({ tools: [] }));
      open("mcp", { Extensions: async () => ({ mcp_servers: [server] }), ProbeMCP: probe }, options);
      await click("Open");
      expect(screen.getByRole("button", { name: "Save" })).toBeDisabled();
      expect(screen.getByRole("button", { name: "Connect & list tools" })).toBeDisabled();
      expect(probe).not.toHaveBeenCalled();
    },
  );
});

const focus = "plugin:observer/west";
const other = "service:checkout";
const graph = {
  nodes: [
    { ref: focus, label: "West", kind: "plugin", attrs: { owner: "infra" } },
    { ref: other, label: "Checkout", kind: "service" },
  ],
  edges: [
    { src: other, dst: focus, relation: "depends_on", source: "declared" },
    { src: focus, dst: other, relation: "related_to", source: "derived" },
  ],
};

describe("Capability graph", () => {
  it("never substitutes a different node when a trace reference is missing in a truncated neighborhood", async () => {
    const read = vi.fn(async () => ({ ...graph, truncated: true }));
    open("tools", { GraphNeighborhood: read }, { ref: "run:missing" });
    expect(await screen.findByText(/missing from the returned graph/)).toBeInTheDocument();
    expect(read).toHaveBeenCalledWith("run:missing", 2);
    expect(screen.queryByRole("button", { name: "Declare relation" })).toBeNull();
    expect(screen.queryByRole("button", { name: /Remove relation/ })).toBeNull();
  });

  it("does not request a remote admin inventory as a viewer", async () => {
    const inventory = vi.fn(async () => ({}));
    open("plugins", { Plugins: inventory }, { viewer: true });
    expect(await screen.findByText(/plugin inventory requires the admin role/)).toBeInTheDocument();
    expect(inventory).not.toHaveBeenCalled();
  });

  it("opens a plugin instance, preserves incoming edge direction when removing and adds an outgoing edge", async () => {
    const remove = vi.fn(async () => undefined);
    const add = vi.fn(async () => ({}));
    const neighborhood = vi.fn(async () => graph);
    open("plugins", {
      Plugins: async () => ({
        kinds: [{ name: "observer", multi: true }],
        compiled: [{ kind: "observer", name: "collector", description: "Observes" }],
        active: [{ kind: "observer", name: "collector", instance: "west" }],
        tools: ["probe"],
      }),
      GraphNeighborhood: neighborhood,
      GraphUnrelate: remove,
      GraphRelate: add,
    });
    await click("View in graph");
    expect(await screen.findByText("infra")).toBeInTheDocument();
    expect(neighborhood).toHaveBeenCalledWith(focus, 2);
    await click(/Remove relation/);
    await waitFor(() => expect(remove).toHaveBeenCalledWith(other, focus, "depends_on"));
    await waitFor(() => expect(screen.getByRole("button", { name: "Declare relation" })).toBeEnabled());
    await click("Declare relation");
    change("Target ref", " tool:a@1 ");
    change("Relation", "provides");
    await click("Add relation");
    await waitFor(() => expect(add).toHaveBeenCalledWith(focus, "tool:a@1", "provides", 1));
  });

  it("filters and navigates by keyboard even when the projection cannot refresh, with no viewer actions", async () => {
    const search = vi.fn(async () => ({ nodes: [graph.nodes[0]] }));
    const neighborhood = vi.fn(async () => graph);
    const sync = vi.fn(async () => {
      throw new Error("403 forbidden");
    });
    open(
      "graph",
      { Capabilities: sync, GraphSearch: search, GraphNeighborhood: neighborhood },
      { viewer: true, local: true },
    );
    expect(screen.queryByRole("tab", { name: "Plugins" })).toBeNull();
    expect(await screen.findByText(/Refresh failed/)).toBeInTheDocument();
    expect(sync).toHaveBeenCalledWith(30);
    change("Search capabilities, memories, services or runs", " West ");
    await click("Capabilities");
    await waitFor(() =>
      expect(search).toHaveBeenLastCalledWith("West", ["tool", "skill", "mcp_server", "plugin"], 60),
    );
    await click(/West/);
    const diagram = await screen.findByRole("group", { name: "Graph" });
    expect(screen.queryByRole("button", { name: /Declare relation|Remove relation/ })).toBeNull();
    fireEvent.keyDown(within(diagram).getByRole("button", { name: "Checkout" }), { key: "Enter" });
    await waitFor(() => expect(neighborhood).toHaveBeenLastCalledWith(other, 2));
  });
});
