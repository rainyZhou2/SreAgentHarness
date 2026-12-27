import { act, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { App } from "../app/App";
import { ConnectedApp } from "../app/ConnectedApp";
import type { AppBridge } from "../bridge/types";
import { useUiStore } from "../state/uiStore";
import { installMockBridge } from "./bridge";
import { projectionEnvelope, testRunID, testSettings, testWhoami } from "./fixtures";
import { renderWithProviders } from "./render";

function renderWorkspace(overrides: Partial<AppBridge> = {}) {
  installMockBridge(overrides);
  renderWithProviders(
    <ConnectedApp
      boot={{
        connected: true,
        whoami: { ...testWhoami, roles: ["admin"] },
        settings: { ...testSettings, mode: "local" },
      }}
      refreshBoot={async () => undefined}
    />,
  );
  return userEvent.setup();
}

describe("Desktop workspace", () => {
  beforeEach(() => useUiStore.setState(useUiStore.getInitialState(), true));
  afterEach(() => vi.unstubAllGlobals());

  it("keeps a locked SSO session isolated on reload", async () => {
    const whoami = vi.fn(async () => testWhoami);
    installMockBridge({
      GetSettings: async () => ({ ...testSettings, mode: "remote", oidc: { issuer: "https://issuer.test", client_id: "desktop" } }),
      Locked: async () => true,
      Whoami: whoami,
    });
    renderWithProviders(<App />);
    expect(await screen.findByRole("dialog", { name: "Session locked" })).toBeVisible();
    expect(whoami).not.toHaveBeenCalled();
  });

  it("edits a remote connection without signing out of the current workspace", async () => {
    const disconnect = vi.fn();
    installMockBridge({ Disconnect: disconnect });
    const user = userEvent.setup();
    renderWithProviders(<App />);
    await user.click(await screen.findByRole("button", { name: "Settings" }));
    await user.click(screen.getByRole("button", { name: "Edit connection" }));
    const form = within(screen.getByRole("dialog", { name: "Edit connection" }));
    expect(form.getByLabelText("Server URL")).toHaveValue(testSettings.server_url);
    expect(disconnect).not.toHaveBeenCalled();
  });

  it("loads the next history page without duplicate conversations", async () => {
    const item = { id: "1", title: "First session" };
    const search = vi.fn(async (_status, _q, _limit, cursor) => cursor
      ? { sessions: [item, { id: "2", title: "Older session" }] }
      : { sessions: [item], next_cursor: "older" });
    const user = renderWorkspace({ SearchSessions: search });
    await user.click(await screen.findByRole("button", { name: "Load older conversations" }));
    expect(await screen.findByRole("button", { name: "Older session" })).toBeVisible();
    expect(search).toHaveBeenLastCalledWith("active", "", 100, "older");
    expect(screen.getAllByRole("button", { name: item.title })).toHaveLength(1);
    expect(screen.queryByRole("button", { name: "Load older conversations" })).toBeNull();
  });

  it("opens an approval notification and resumes with the durable cursor after token deltas", async () => {
    const handlers = new Map<string, (event: unknown) => void>();
    window.runtime = { EventsOn(name, cb) {
      handlers.set(name, cb);
      return () => { handlers.delete(name); };
    }};
    const watch = vi.fn(async () => undefined);
    const user = renderWorkspace({
      WatchRun: watch,
      Transcript: async () => ({ turns: [{ id: "t", run_id: testRunID, text: "check", status: "RUNNING" }] }),
    });
    act(() => handlers.get("approvals:open")?.({ session_id: "session-test-1" }));
    await waitFor(() => expect(watch).toHaveBeenCalledWith(testRunID, 0));
    act(() => {
      handlers.get("run:delta")?.({ run_id: testRunID, delta: { delta_seq: 850, event: { text: "test" } } });
      handlers.get("run:stream-error")?.({ run_id: testRunID, error: "interrupted" });
    });
    await user.click(await screen.findByRole("button", { name: /Reconnect/i }));
    await waitFor(() => expect(watch).toHaveBeenCalledTimes(2));
    expect(watch).toHaveBeenLastCalledWith(testRunID, 0);
  });

  it("saves desktop preferences and exports a diagnostic file only on request", async () => {
    const save = vi.fn(async () => undefined);
    const diagnostics = vi.fn(async () => "/downloads/diagnostics.json");
    const user = renderWorkspace({ SetPreferences: save, ExportDiagnostics: diagnostics });
    await user.click(screen.getByRole("button", { name: "Settings" }));
    await user.click(screen.getByRole("button", { name: "General" }));
    await user.click(screen.getByLabelText("Approval notifications"));
    await waitFor(() => expect(screen.getByLabelText("Approval notifications")).not.toBeChecked());
    await user.selectOptions(screen.getByLabelText("Inbox refresh interval (seconds)"), "15");
    await waitFor(() => expect(save).toHaveBeenLastCalledWith(expect.objectContaining({
      poll_seconds: 15, notify_off: true, no_glass: false,
    })));
    await user.click(screen.getByRole("button", { name: "About & diagnostics" }));
    expect(await screen.findByText("running")).toBeVisible();
    expect(diagnostics).not.toHaveBeenCalled();
    await user.click(screen.getByRole("button", { name: "Export diagnostics" }));
    expect(await screen.findByText("/downloads/diagnostics.json")).toBeVisible();
  });

  it("keeps the visible preference if persistence fails", async () => {
    const user = renderWorkspace({ SetPreferences: async () => { throw new Error("disk full"); } });
    await user.click(screen.getByRole("button", { name: "Settings" }));
    await user.click(screen.getByRole("button", { name: "General" }));
    await user.click(screen.getByLabelText("Translucent surfaces"));
    expect(await screen.findByText(/disk full/i)).toBeInTheDocument();
    expect(screen.getByLabelText("Translucent surfaces")).toBeChecked();
  });

  it("appends a template without changing pasted logs or starting a run", async () => {
    const createSession = vi.fn();
    const user = renderWorkspace({ CreateSession: createSession });
    const input = screen.getByPlaceholderText<HTMLTextAreaElement>(/Describe a task/);
    await user.type(input, "checkout 504  ");
    await user.click(screen.getByRole("button", { name: /Diagnose GPU \/ inference/ }));
    expect(input).toHaveFocus();
    expect(input.value).toMatch(/^checkout 504  \nInvestigate TTFT/);
    expect(createSession).not.toHaveBeenCalled();
  });

  it("keeps destinations accessible when collapsed and applies theme changes immediately", async () => {
    const storage = new Map<string, string>();
    vi.stubGlobal("localStorage", {
      getItem: (key: string) => storage.get(key) ?? null,
      setItem: (key: string, value: string) => storage.set(key, value),
      clear: () => storage.clear(),
    });
    const save = vi.fn(async () => undefined);
    const user = renderWorkspace({ SetPreferences: save });
    await user.click(screen.getByRole("button", { name: "Dark" }));
    expect(save).toHaveBeenCalledWith(expect.objectContaining({ theme: "dark" }));
    expect(document.documentElement.dataset.theme).toBe("dark");
    expect(localStorage.getItem("sre.ui.theme")).toBe("dark");
    await user.click(screen.getByRole("button", { name: "Collapse sidebar" }));
    await user.click(screen.getByRole("button", { name: "Tasks" }));
    expect(screen.getByRole("dialog", { name: "Tasks" })).toBeInTheDocument();
    await user.keyboard("{Escape}");
    expect(screen.getByRole("button", { name: "New chat" })).toBeEnabled();
  });

  it("opens the model section directly from the composer", async () => {
    const user = renderWorkspace();
    await user.click(screen.getByTitle("Model"));
    await user.click(screen.getByRole("button", { name: "Manage models" }));
    expect(screen.getByRole("button", { name: "Models" })).toHaveAttribute("aria-current", "page");
  });

  it("shows only the selected tool steps and keeps unavailable references visible", async () => {
    const step = { id: "step-3", seq: 3, kind: "tool", executor_name: "tool", status: "SUCCEEDED" };
    const runSteps = vi.fn(async () => ({
      steps: [
        { ...step, input: { name: "metrics.query" }, output: { p99: 1800 } },
        { ...step, id: "step-4", executor_name: "another.tool" },
      ],
    }));
    useUiStore.getState().openDrawer({
      type: "tool-group",
      runId: testRunID,
      block: { step_ids: ["step-3", "step-missing"] },
    });
    const user = renderWorkspace({ RunSteps: runSteps });
    const details = within(screen.getByRole("dialog", { name: "Tool steps" }));
    expect(await details.findByText("metrics.query")).toBeInTheDocument();
    expect(runSteps).toHaveBeenCalledWith(testRunID, true);
    expect(details.getByText("Succeeded")).toBeInTheDocument();
    expect(details.getByText("step-missing")).toBeInTheDocument();
    expect(details.queryByText("another.tool")).not.toBeInTheDocument();
    await user.click(details.getByText("Input / output"));
    expect(details.getByText(/1800/)).toBeVisible();
  });

  it("refreshes stale sidebar activity if a short run finished before the watch started", async () => {
    const session = { id: "test-session", title: "Checkout", latest_run_id: testRunID };
    const searchSessions = vi.fn(async () => ({ sessions: [{ ...session, active_turns: 0 }] }));
    searchSessions.mockResolvedValueOnce({ sessions: [{ ...session, active_turns: 1 }] });
    useUiStore.getState().setCurrentSession(session.id);
    renderWorkspace({
      SearchSessions: searchSessions,
      GetRunProjection: async () => projectionEnvelope([], { status: "COMPLETED" }),
    });
    await waitFor(() => expect(searchSessions).toHaveBeenCalledTimes(2));
    const chat = screen.getByRole("button", { name: "Checkout" });
    await waitFor(() => expect(chat).not.toHaveTextContent("Run active"));
  });

  it("keeps local credentials out of the team login and restores focus on nested Escape", async () => {
    const connect = vi.fn();
    const user = renderWorkspace({ Connect: connect });
    await user.click(screen.getByRole("button", { name: "Settings" }));
    const useRemote = screen.getByRole("button", { name: "Use remote server" });
    await user.click(useRemote);
    const dialog = within(screen.getByRole("dialog", { name: "Use remote server" }));
    expect(dialog.getByLabelText("Server URL")).toHaveValue("");
    expect(dialog.getByLabelText("Bearer token", { selector: "input[type=password]" })).toHaveValue("");
    await user.keyboard("{Escape}");
    expect(screen.getAllByRole("dialog")).toHaveLength(1);
    expect(useRemote).toHaveFocus();
    expect(connect).not.toHaveBeenCalled();
  });

  it("prevents dismissal while connecting and lets the user return after an error", async () => {
    let fail!: (reason: Error) => void;
    const pending = new Promise<never>((_, reject) => { fail = reject; });
    const connect = vi.fn(() => pending);
    const user = renderWorkspace({ Connect: connect });
    await user.click(screen.getByRole("button", { name: "Settings" }));
    await user.click(screen.getByRole("button", { name: "Use remote server" }));
    const login = screen.getByRole("dialog", { name: "Use remote server" });
    const form = within(login);
    await user.type(form.getByLabelText("Server URL"), "https://team.example.com");
    await user.type(form.getByLabelText("Bearer token", { selector: "input[type=password]" }), "test");
    await user.click(form.getByRole("button", { name: "Connect" }));
    await waitFor(() => expect(login).toHaveAttribute("aria-busy", "true"));
    await user.keyboard("{Escape}");
    expect(login).toBeInTheDocument();
    fail(new Error("Connection failed"));
    await waitFor(() => expect(login).toHaveAttribute("aria-busy", "false"));
    expect(connect).toHaveBeenCalledTimes(1);
    await user.keyboard("{Escape}");
    expect(login).not.toBeInTheDocument();
    expect(screen.getByRole("dialog", { name: "Settings" })).toBeInTheDocument();
  });
});
