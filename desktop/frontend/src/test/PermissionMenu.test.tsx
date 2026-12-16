import { act, fireEvent, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { App } from "../app/App";
import type { AppBridge } from "../bridge/types";
import { createQueryClient } from "../lib/queryClient";
import { useUiStore } from "../state/uiStore";
import { installMockBridge } from "./bridge";
import { testSettings, testWhoami } from "./fixtures";
import { renderWithProviders } from "./render";

function renderApp(overrides: Partial<AppBridge> = {}) {
  installMockBridge({
    Whoami: async () => ({ ...testWhoami, roles: ["admin"] }),
    ...overrides,
  });
  const queryClient = createQueryClient();
  queryClient.setQueryDefaults(["tools"], { retryDelay: 0 });
  renderWithProviders(<App />, { queryClient });
  return userEvent.setup();
}

async function openAccountPermissions(user: ReturnType<typeof userEvent.setup>) {
  await user.click(await screen.findByRole("button", { name: "Settings" }));
  await user.click(screen.getByRole("button", { name: "View effective permissions" }));
  return within(screen.getByRole("dialog", { name: "Effective permissions" }));
}

describe("Tool approvals", () => {
  beforeEach(() => useUiStore.setState(useUiStore.getInitialState(), true));

  it("refreshes the actual roles, scope and tool policy and removes stale admin controls", async () => {
    const whoami = vi.fn().mockResolvedValueOnce({
      ...testWhoami, roles: ["approver", "admin"],
      scope: { resources: ["prod/checkout"], max_risk: "R1", event_sources: ["monitoring"] },
    }).mockResolvedValue({ ...testWhoami, roles: ["viewer"] });
    const tools = vi.fn().mockResolvedValueOnce({
      profile: "operations",
      tools: [
        { name: "metrics.query", enabled: true },
        { name: "cluster.change", enabled: true, allowed_by_profile: false },
        { name: "logs.read", enabled: false },
      ],
    }).mockResolvedValue({ profile: "readonly", tools: [{ name: "logs.read", enabled: true }] });
    const user = renderApp({ Whoami: whoami, Tools: tools });
    const details = await openAccountPermissions(user);
    expect(await details.findByText("1 / 3")).toBeVisible();
    for (const value of ["Administrator", "Approver", "prod/checkout", "R1", "monitoring", "operations", "Blocked by profile 1"]) {
      expect(details.getByText(value)).toBeVisible();
    }
    await user.click(details.getByRole("button", { name: "Refresh permissions" }));
    expect(await details.findByText("Refreshed")).toBeVisible();
    expect(details.getByText("Viewer")).toBeVisible();
    expect(details.getByText("readonly")).toBeVisible();
    expect(details.queryByText("prod/checkout")).not.toBeInTheDocument();
    await user.keyboard("{Escape}");
    expect(screen.getByRole("button", { name: "View effective permissions" })).toHaveFocus();
    await user.keyboard("{Escape}");
    await user.click(screen.getByRole("button", { name: "Skills & tools" }));
    expect(await screen.findByRole("button", { name: /logs.read/ })).toBeDisabled();
  });

  it("keeps the slash picker, account details and tool switches consistent under profile restrictions", async () => {
    let enabled = true;
    const toggle = vi.fn(async (_name: string, value: boolean) => { enabled = value; });
    const user = renderApp({
      Tools: async () => ({
        tools: [
          { name: "metrics.query", enabled },
          { name: "cluster.change", enabled: true, allowed_by_profile: false },
        ],
      }),
      SetToolEnabled: toggle,
    });
    const input = await screen.findByPlaceholderText(/Describe a task/);
    await user.type(input, "/");
    expect(await screen.findByRole("option", { name: /metrics.query/ })).toBeVisible();
    expect(screen.queryByRole("option", { name: /cluster.change/ })).not.toBeInTheDocument();
    await user.keyboard("{Escape}");
    await user.click(screen.getByRole("button", { name: "Skills & tools" }));
    const dialog = within(screen.getByRole("dialog", { name: "Skills & tools" }));
    expect(dialog.getByText("Blocked by profile")).toBeVisible();
    expect(dialog.queryByRole("button", { name: /cluster.change/ })).not.toBeInTheDocument();
    const control = dialog.getByRole("button", { name: /metrics.query/ });
    await user.click(control);
    await waitFor(() => expect(control).toHaveAttribute("aria-pressed", "false"));
    expect(toggle).toHaveBeenCalledExactlyOnceWith("metrics.query", false);
    await user.keyboard("{Escape}");
    const details = await openAccountPermissions(user);
    expect(details.getByText("0 / 2")).toBeVisible();
    await user.keyboard("{Escape}{Escape}");
    await user.clear(input);
    await user.type(input, "/");
    expect(screen.queryByRole("option")).not.toBeInTheDocument();
  });

  it("selects an approval mode by keyboard without changing the draft or the account", async () => {
    const send = vi.fn(async () => ({ turn: { id: "turn-a", run_id: "run-a" } }));
    const user = renderApp({ SendTurn: send, Whoami: async () => testWhoami });
    const input = await screen.findByPlaceholderText(/Describe a task/);
    await user.type(input, "checkout");
    const trigger = screen.getByRole("button", { name: "Auto-review" });
    act(() => trigger.focus());
    await user.keyboard("{ArrowDown}");
    const menu = within(screen.getByRole("menu", { name: "Tool approvals" }));
    expect(menu.queryByText("Approver")).not.toBeInTheDocument();
    expect(menu.getByRole("menuitemradio", { checked: true })).toHaveFocus();
    await user.keyboard("{ArrowUp}");
    expect(menu.getByRole("menuitemradio", { name: "Ask for approval" })).toHaveFocus();
    await user.keyboard("{Enter}");
    expect(trigger).toHaveFocus();
    expect(trigger).toHaveTextContent("Ask for approval");
    expect(input).toHaveValue("checkout");
    expect(send).not.toHaveBeenCalled();
    await user.click(screen.getByRole("button", { name: "Send" }));
    await waitFor(() => expect(send).toHaveBeenCalledExactlyOnceWith(
      "session-test-1", "checkout", expect.objectContaining({ tool_approval_mode: "ask" }),
    ));
    expect(await screen.findByRole("button", { name: "Ask for approval" })).toBeVisible();
    await user.click(screen.getByRole("button", { name: "New chat" }));
    expect(screen.getByRole("button", { name: "Auto-review" })).toBeVisible();
  });

  it("requires confirmation for full access and resets it when changing chats", async () => {
    const send = vi.fn(async () => ({ turn: { id: "turn-a", run_id: "run-a" } }));
    const user = renderApp({ SendTurn: send });
    const trigger = await screen.findByRole("button", { name: "Auto-review" });
    await user.click(trigger);
    await user.click(screen.getByRole("menuitemradio", { name: "Full access" }));
    await user.click(screen.getByRole("button", { name: "Cancel" }));
    expect(trigger).toHaveTextContent("Auto-review");
    expect(trigger).toHaveFocus();
    await user.keyboard("{ArrowUp}{End}{Enter}");
    await user.click(screen.getByRole("button", { name: "Enable full access" }));
    expect(trigger).toHaveTextContent("Full access");
    await user.type(screen.getByPlaceholderText(/Describe a task/), "check{Enter}");
    await waitFor(() => expect(send).toHaveBeenCalledExactlyOnceWith(
      "session-test-1", "check", expect.objectContaining({ tool_approval_mode: "full" }),
    ));
    expect(await screen.findByRole("button", { name: "Full access" })).toBeVisible();
    await user.click(screen.getByRole("button", { name: "New chat" }));
    expect(screen.getByRole("button", { name: "Auto-review" })).toBeVisible();
  });

  it("does not offer modes that a legacy server cannot enforce", async () => {
    const user = renderApp({ Whoami: async () => ({ subject: "alice", roles: ["admin"] }) });
    await user.click(await screen.findByRole("button", { name: "Server policy" }));
    expect(screen.getByText(/not confirmed support/)).toBeVisible();
    for (const option of screen.getAllByRole("menuitemradio")) {
      expect(option).toBeDisabled();
      expect(option).toHaveAttribute("aria-checked", "false");
    }
  });

  it("does not infer admin from local mode or present malformed data as an empty catalog", async () => {
    const user = renderApp({
      GetSettings: async () => ({ ...testSettings, mode: "local" }),
      Whoami: async () => ({ ...testWhoami, roles: [] }),
      Tools: async () => ({ tools: [{ name: "unknown" }] }),
    });
    const details = await openAccountPermissions(user);
    expect(await details.findByText("Tool status unavailable")).toBeVisible();
    expect(details.queryByText("0 / 0")).not.toBeInTheDocument();
    await user.keyboard("{Escape}");
    expect(within(screen.getByRole("dialog")).getByText("Unverified")).toBeVisible();
  });

  it("marks cached permissions as offline and disables tool changes", async () => {
    const user = renderApp({ Tools: async () => ({ tools: [{ name: "metrics.query", enabled: true }] }) });
    const details = await openAccountPermissions(user);
    expect(await details.findByText("1 / 1")).toBeVisible();
    fireEvent(window, new Event("offline"));
    try {
      expect(details.getByText(/Reconnect to verify/)).toBeVisible();
      expect(details.queryByText("1 / 1")).not.toBeInTheDocument();
      await user.keyboard("{Escape}{Escape}");
      await user.click(screen.getByRole("button", { name: "Skills & tools" }));
      expect(screen.getByRole("button", { name: /metrics.query/ })).toBeDisabled();
    } finally {
      fireEvent(window, new Event("online"));
    }
  });
});
