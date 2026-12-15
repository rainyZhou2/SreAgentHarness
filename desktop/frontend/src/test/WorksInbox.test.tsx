import { fireEvent, screen, waitFor } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import { ConnectionContext, type ConnectionContextValue } from "../features/connect/ConnectionContext";
import { WorksInbox } from "../features/works/WorksInbox";
import { installMockBridge } from "./bridge";
import { testSettings, testWhoami } from "./fixtures";
import { renderWithProviders } from "./render";

const connection: ConnectionContextValue = {
  settings: testSettings,
  whoami: testWhoami,
  scope: "test-scope",
  mode: "local",
  offline: false,
  lastSyncedAt: undefined,
  reconnect: async () => undefined,
  refreshHealth: vi.fn(async () => undefined) as unknown as ConnectionContextValue["refreshHealth"],
};

describe("WorksInbox", () => {
  it("sends a pause command with the Work version", async () => {
    const command = vi.fn(async () => ({ status: "APPLIED" }));
    installMockBridge({
      ListWorks: async () => ({
        items: [
          {
            id: "work-1",
            title: "Checkout stabilization",
            kind: "incident",
            status: "ACTIVE",
            version: 3,
            updated_at: new Date().toISOString(),
          },
        ],
      }),
      WorkView: async () => ({
        work: {
          id: "work-1",
          title: "Checkout stabilization",
          kind: "incident",
          status: "ACTIVE",
          version: 3,
        },
        view: {
          controls: ["pause"],
          waiting_on: "approval pending",
          stages: [{ id: "investigate", status: "current" }],
        },
      }),
      WorkCommand: command,
    });

    renderWithProviders(
      <ConnectionContext.Provider value={connection}>
        <WorksInbox />
      </ConnectionContext.Provider>,
    );
    expect(await screen.findByText("Checkout stabilization")).toBeInTheDocument();
    fireEvent.click(await screen.findByRole("button", { name: "Pause" }));

    await waitFor(() =>
      expect(command).toHaveBeenCalledWith("work-1", "pause", {}, 3, ""),
    );
  });

  it("renders approval diff card provenance, invalidated recommendation warning, attribution, and binds DecideAction to intent_hash", async () => {
    const decideAction = vi.fn(async () => ({ state: "READY" }));
    installMockBridge({
      ListWorks: async () => ({
        items: [
          {
            id: "work-2",
            title: "Search Beijing P99 Rollback",
            kind: "incident",
            status: "WAITING",
            version: 5,
            updated_at: new Date().toISOString(),
          },
        ],
      }),
      WorkView: async () => ({
        work: {
          id: "work-2",
          title: "Search Beijing P99 Rollback",
          kind: "incident",
          status: "WAITING",
          version: 5,
          goal: { intent: "rollback search-api", subject_refs: ["deployment://prod/search-bj"] },
        },
        actions: [
          {
            id: "act-99",
            action_name: "deployment.rollback",
            target_ref: "deployment://prod/search-bj",
            state: "WAITING_APPROVAL",
            risk: "R2",
            intent_hash: "sha256:pinned-intent-99",
          },
        ],
        approval_cards: {
          "act-99": {
            action_id: "act-99",
            target_version: "14",
            intent_hash: "sha256:pinned-intent-99",
            verification_window: "2m",
            stable_for: "3m",
            preview: {
              provenance: "server_dry_run",
              diffs: [
                {
                  field: "spec.template.spec.containers[0].image",
                  before: "search:v2.4.0",
                  after: "search:v2.3.9",
                },
              ],
              estimated_impact: "roll back 6 pods in cn-beijing",
              rollback_prerequisite: "revision 13 retained",
            },
          },
        },
        experience: {
          attribution: {
            change_effect: "UNKNOWN",
            user_recovery: "NOT_RECOVERED",
            root_cause: "PROBABLE",
            actions: [{ action_id: "act-99", contribution: "UNIDENTIFIABLE" }],
          },
        },
        invalidated_recommendations: [
          {
            template: "service-release-incident",
            action: "deployment.rollback",
            target: "deployment://prod/search-bj",
            reasons: ["new_evidence_invalidated_review"],
          },
        ],
      }),
      DecideAction: decideAction,
    });

    renderWithProviders(
      <ConnectionContext.Provider value={connection}>
        <WorksInbox />
      </ConnectionContext.Provider>,
    );

    expect(await screen.findByText("Server dry-run")).toBeInTheDocument();
    expect(screen.getByText("search:v2.3.9")).toBeInTheDocument();
    expect(screen.getByText(/Historical recommendation invalidated/)).toBeInTheDocument();
    expect(screen.getByText(/PROBABLE/)).toBeInTheDocument();

    fireEvent.click(screen.getByRole("button", { name: "Approve" }));
    await waitFor(() =>
      expect(decideAction).toHaveBeenCalledWith("act-99", true, "sha256:pinned-intent-99", ""),
    );
  });
});
