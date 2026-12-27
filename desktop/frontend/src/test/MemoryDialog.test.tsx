import { act, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";

import type { AppBridge } from "../bridge/types";
import { ConnectionContext, type ConnectionContextValue } from "../features/connect/ConnectionContext";
import { MemoryDialog } from "../features/memory/MemoryDialog";
import { learnedKey } from "../features/memory/useLearnedMemories";
import { useUiStore } from "../state/uiStore";
import { installMockBridge } from "./bridge";
import { testSettings, testWhoami } from "./fixtures";
import { renderWithProviders } from "./render";

const memory = {
  id: "m1",
  title: "Queue limit",
  content: "Limit is 500",
  scope: "service",
  scope_id: "checkout",
  version: 7,
  status: "VERIFIED",
  subject: "limit",
  confidence: 0.82,
  trust: "T2",
  memory_type: "semantic",
  source_refs: ["run:abc"],
  evidence_refs: ["log:123"],
};
const candidate = { ...memory, id: "m2", status: "CANDIDATE", title: "New limit" };
const approved = { ...memory, id: "m3", status: "APPROVED", title: "Old limit", content: "Limit is 400" };
const stale = { ...memory, id: "m4", status: "STALE", title: "Stale limit" };
const suggestions = {
  proposals: [
    {
      id: "p1",
      signal: "duplicate",
      status: "PENDING",
      reason: "Equivalent facts",
      evidence: ["run:123"],
      targets: [{ ...approved, memory_id: "m3" }],
      keeper: { ...memory, memory_id: "m1" },
    },
  ],
};

function renderMemory(overrides: Partial<AppBridge> = {}, roles = ["admin"], offline = false) {
  const user = userEvent.setup();
  const connection: ConnectionContextValue = {
    settings: testSettings,
    whoami: { ...testWhoami, roles },
    scope: "test-scope",
    mode: "remote",
    offline,
    lastSyncedAt: undefined,
    reconnect: async () => undefined,
    refreshHealth: vi.fn(),
  };
  const app = installMockBridge({
    LearnedMemoriesPage: async (status) => ({
      memories: [memory, candidate, approved, stale].filter((item) => item.status === status),
    }),
    CurationSuggestions: async () => suggestions,
    ...overrides,
  });
  const { queryClient } = renderWithProviders(
    <ConnectionContext.Provider value={connection}>
      <MemoryDialog />
    </ConnectionContext.Provider>,
  );
  return { user, app, queryClient };
}

async function openLearned(user: ReturnType<typeof userEvent.setup>) {
  await user.click(screen.getByRole("tab", { name: /Learned by the agent/ }));
}

const button = (name: string) => screen.getByRole("button", { name });
const dialog = (name: string) => within(screen.getByRole("dialog", { name }));

describe("Memory governance", () => {
  it("shows recallable preferences, preserves multiline values, reports redactions and deletes by canonical key", async () => {
    const save = vi.fn(async () => ({ redactions: 2 }));
    const remove = vi.fn(async () => undefined);
    const { user } = renderMemory(
      {
        MyMemories: async () => ({
          memories: [
            {
              title: "Answer language",
              subject: "pref:answer_language",
              status: "APPROVED",
              content: "English",
            },
            { title: "retired", status: "REVOKED", content: "old" },
          ],
        }),
        SetMyMemory: save,
        DeleteMyMemory: remove,
      },
      ["viewer"],
    );
    expect(await screen.findByText("Answer language")).toBeVisible();
    expect(screen.queryByText("retired")).not.toBeInTheDocument();
    await user.click(button("Edit"));
    const value = screen.getByLabelText("Value");
    await user.type(value, "{Enter}Conclusion first");
    await user.click(button("Save"));
    expect(save).toHaveBeenCalledWith("Answer language", "English\nConclusion first");
    await waitFor(() => expect(useUiStore.getState().notice).toContain("redacted · 2"));
    await user.click(button("Delete"));
    await user.click(dialog("Delete memory?").getByRole("button", { name: "Delete" }));
    expect(remove).toHaveBeenCalledWith("answer_language");
  });

  it("presents evidence and related memory and pins approval to the viewed verified version", async () => {
    const approve = vi.fn(async () => undefined);
    const { user, queryClient } = renderMemory({ ApproveMemory: approve });
    expect(await screen.findByRole("tab", { name: /Learned by the agent 3/ })).toBeVisible();
    await openLearned(user);
    const verified = within(await screen.findByRole("region", { name: "Machine verified" }));
    expect(await verified.findByText("Limit is 400")).toBeVisible();
    expect(screen.getAllByText(/Confidence 82%/)).toHaveLength(2);
    expect(screen.getAllByText(/run:abc · log:123/)).toHaveLength(2);
    expect(
      within(screen.getByRole("region", { name: "Awaiting verification" })).queryByText("Approve"),
    ).toBeNull();
    await user.click(button("Approve"));
    act(() => {
      queryClient.setQueryData([...learnedKey("test-scope"), "VERIFIED", "", ""], {
        memories: [{ ...memory, version: 8, title: "Changed during review" }],
      });
    });
    expect(await screen.findByText("Changed during review")).toBeVisible();
    expect(dialog("Approve").getByText("Queue limit")).toBeVisible();
    await user.click(dialog("Approve").getByRole("button", { name: "Approve" }));
    expect(approve).toHaveBeenCalledExactlyOnceWith("m1", 7);
  });

  it("does not automatically approve revised material and preserves the user's draft after a conflict", async () => {
    const revise = vi.fn(async () => {
      throw new Error("409 version_conflict");
    });
    const approve = vi.fn();
    const { user } = renderMemory({ ReviseMemory: revise, ApproveMemory: approve });
    await openLearned(user);
    await user.click(
      within(await screen.findByRole("region", { name: "Machine verified" })).getByRole("button", {
        name: "Edit",
      }),
    );
    await user.type(screen.getByLabelText("Value"), " per pod");
    await user.click(button("Save for verification"));
    expect(await screen.findByText(/Check the latest version/)).toBeVisible();
    expect(screen.getByLabelText("Value")).toHaveValue("Limit is 500 per pod");
    expect(button("Save for verification")).toBeDisabled();
    expect(revise).toHaveBeenCalledExactlyOnceWith(
      "m1",
      7,
      "Queue limit",
      "Limit is 500 per pod",
      "review revision",
      [],
    );
    expect(approve).not.toHaveBeenCalled();
  });

  it("requires fresh evidence and a revision to return a stale memory to verification", async () => {
    const revise = vi.fn(async () => ({ memory: { id: "m4", version: 8, status: "CANDIDATE" } }));
    const approve = vi.fn();
    const { user } = renderMemory({ ReviseMemory: revise, ApproveMemory: approve });
    await openLearned(user);
    await user.click(button("Set aside"));
    await user.click(await screen.findByRole("button", { name: "Restore" }));
    await user.type(screen.getByLabelText("Value"), " now");
    expect(button("Save for verification")).toBeDisabled();
    await user.type(screen.getByLabelText("New evidence reference"), "run:later");
    await user.click(button("Save for verification"));
    expect(revise).toHaveBeenCalledExactlyOnceWith(
      "m4",
      7,
      "Stale limit",
      "Limit is 500 now",
      "revised with new evidence",
      ["log:123", "run:later"],
    );
    expect(approve).not.toHaveBeenCalled();
    await waitFor(() => expect(useUiStore.getState().notice).toContain("Machine verification is pending"));
  });

  it("sends reviewed statuses and reasons only after confirmation", async () => {
    const review = vi.fn(async () => undefined);
    const { user } = renderMemory({ ReviewMemory: review });
    await openLearned(user);
    await user.click(
      within(await screen.findByRole("region", { name: "Awaiting verification" })).getByRole("button", {
        name: "Reject",
      }),
    );
    expect(review).not.toHaveBeenCalled();
    await user.type(screen.getByLabelText("Reason (optional)"), "Incorrect limit");
    await user.click(dialog("Reject this memory?").getByRole("button", { name: "Reject" }));
    expect(review).toHaveBeenCalledWith("m2", "CANDIDATE", "reject", "Incorrect limit");
    await waitFor(() => expect(screen.queryByRole("dialog", { name: "Reject this memory?" })).toBeNull());
    await user.click(button("Approved"));
    await user.click(await screen.findByRole("button", { name: "Archive" }));
    await user.click(dialog("Archive this memory?").getByRole("button", { name: "Archive" }));
    expect(review).toHaveBeenCalledWith("m3", "APPROVED", "archive", "");
  });

  it("distinguishes operator scans from approver decisions", async () => {
    const run = vi.fn(async () => ({ new_proposals: 1, skipped: ["history"] }));
    const { user } = renderMemory({ RunCuration: run }, ["operator"]);
    await openLearned(user);
    expect(await screen.findByText("Queue limit")).toBeVisible();
    expect(screen.queryByRole("button", { name: "Approve" })).toBeNull();
    await user.click(screen.getByRole("button", { name: /Suggested clean-ups/ }));
    await user.click(await screen.findByRole("button", { name: "Check memories now" }));
    expect(run).toHaveBeenCalledOnce();
    expect(screen.queryByRole("button", { name: "Keep it" })).toBeNull();
    await waitFor(() => expect(useUiStore.getState().notice).toContain("Checks skipped history"));
  });

  it.each([
    ["Set aside", "apply"],
    ["Keep it", "dismiss"],
  ])("allows an approver to %s", async (name, decision) => {
    const decide = vi.fn(async () => undefined);
    const { user } = renderMemory({ DecideCuration: decide }, ["approver"]);
    await openLearned(user);
    await user.click(screen.getByRole("button", { name: /Suggested clean-ups/ }));
    expect(await screen.findByText("Equivalent facts")).toBeVisible();
    expect(screen.getByText("run:123")).toBeVisible();
    expect(screen.queryByText("Check memories now")).toBeNull();
    await user.click(within(screen.getByRole("article")).getByRole("button", { name }));
    expect(decide).toHaveBeenCalledExactlyOnceWith("p1", decision, "");
  });

  it("pages by status and search and resets the cursor when the search changes", async () => {
    const list = vi.fn(async (status: string, query: string, cursor: string) => ({
      memories:
        status === "APPROVED" ? [{ ...approved, title: query + (cursor ? " page 2" : " page 1") }] : [],
      next_cursor: status === "APPROVED" && !cursor ? "next" : undefined,
    }));
    const { user } = renderMemory({ LearnedMemoriesPage: list });
    await openLearned(user);
    await user.click(button("Approved"));
    await user.type(screen.getByRole("searchbox"), "api{Enter}");
    expect(await screen.findByText("api page 1")).toBeVisible();
    await user.click(button("Next page"));
    expect(await screen.findByText("api page 2")).toBeVisible();
    expect(list).toHaveBeenCalledWith("APPROVED", "api", "next");
    await user.type(screen.getByRole("searchbox"), "-2{Enter}");
    expect(await screen.findByText("api-2 page 1")).toBeVisible();
    expect(list).toHaveBeenCalledWith("APPROVED", "api-2", "");
  });

  it("does not expose memory controls while offline", async () => {
    const list = vi.fn();
    renderMemory({ LearnedMemoriesPage: list }, ["admin"], true);
    expect(screen.getByText(/Offline/)).toBeVisible();
    expect(screen.queryByText("Add memory")).toBeNull();
    expect(list).not.toHaveBeenCalled();
  });

  it("shows an unavailable curator without blocking reviews on servers without that route", async () => {
    const { user } = renderMemory({
      CurationSuggestions: async () => {
        throw new Error("404 Not Found");
      },
    });
    await openLearned(user);
    expect(await screen.findByText("Queue limit")).toBeVisible();
    await user.click(screen.getByRole("button", { name: /Suggested clean-ups/ }));
    expect(await screen.findByText("This server does not offer memory clean-ups.")).toBeVisible();
    expect(screen.queryByText("Check memories now")).toBeNull();
  });

  it("reports invalid records and service failures without displaying empty success states", async () => {
    const { user } = renderMemory({
      LearnedMemoriesPage: async () => ({ memories: [{ ...memory, scope: "user" }] }),
      CurationSuggestions: async () => {
        throw new Error("503 service_unavailable");
      },
    });
    await openLearned(user);
    expect(await screen.findAllByText("Invalid memory response")).toHaveLength(2);
    expect(screen.queryByText("Approve")).toBeNull();
    await user.click(screen.getByRole("button", { name: /Suggested clean-ups/ }));
    expect(await screen.findByText(/503 service_unavailable/)).toBeVisible();
    expect(screen.queryByText("No clean-ups suggested.")).toBeNull();
  });
});
