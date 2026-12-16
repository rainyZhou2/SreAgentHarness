import { screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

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
    const user = renderWorkspace();
    await user.click(screen.getByRole("button", { name: "Dark" }));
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
