import { fireEvent, screen, waitFor } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import { ConnectionContext, type ConnectionContextValue } from "../features/connect/ConnectionContext";
import { parseWorkView } from "../bridge/schemas";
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
  it("opens a weekly review without an incident and keeps unknown metrics distinct from zero", async () => {
    const read = vi.fn(async (service: string) => ({
      service, from: "2026-11-01T00:00:00Z", until: "2026-11-08T00:00:00Z",
      observed_hours: 167, missing_hours: ["2026-11-01T00:00:00Z"], risks: ["missing_hours"],
      metrics: { requests: 1070, good_requests: 1060, good_rate: 1060/1070, gpu_minutes: 25,
        impact_minutes: null, gpu_cost_usd_micros: 70000, usd_per_good_request: 0.07/1060,
        review: null, intervention_rate: null, false_positive_rate: null },
      budget: { burn_rate: null, remaining: null }, last_hour_budget: { burn_rate: 0 },
      capacity: null, headroom_rps: null, repeated_tasks: 3, toil_seconds: 480, toil_hours: 167,
      tasks: [{ operation: "check-pods", count: 4, seconds: 480 }],
      releases: [{ change_id: "build-23", good_rate_delta: 0,
        regressed_hours: ["2026-11-02T10:00:00Z"], unpaired_hours: ["2026-11-04T11:00:00Z"] },
        { change_id: "previous-release", good_rate_delta: -0.03 }],
    }));
    installMockBridge({ ServiceReliability: read });
    renderWithProviders(<ConnectionContext.Provider value={connection}><WorksInbox /></ConnectionContext.Provider>);
    fireEvent.click(await screen.findByText("Service reliability"));
    const input = await screen.findByRole("textbox", { name: "Service reference" });
    expect(read).not.toHaveBeenCalled();
    fireEvent.change(input, { target: { value: "service://prod/chat" } });
    fireEvent.click(await screen.findByRole("button", { name: "View last 7 days" }));
    expect(await screen.findByText("167 / 168")).toBeInTheDocument();
    expect(read).toHaveBeenCalledWith("service://prod/chat");
    expect(screen.getByText("Missing hours")).toBeInTheDocument();
    expect(screen.getByText("build-23")).toBeInTheDocument();
    expect(screen.getByText("Hours with canary regression (1)")).toBeInTheDocument();
    expect(screen.getByText("Hours without paired traffic (1)")).toBeInTheDocument();
    expect(screen.getByText("previous-release")).toBeInTheDocument();
    expect(screen.getByText("check-pods")).toBeInTheDocument();
    expect(screen.getByText("0×")).toBeInTheDocument();
    expect(screen.getAllByText("—").length).toBeGreaterThan(2);
    fireEvent.change(input, {target: {value:"service://prod/other"}});
    expect(screen.queryByText("build-23")).not.toBeInTheDocument();
  });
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

const handoverWork = {
  id: "handover-1", generation: 3, kind: "incident", status: "BLOCKED", title: "Gateway latency",
};
const incidentSnapshot = {
  work_id: handoverWork.id,
  generation: 3,
  recovery: { status: "INSUFFICIENT_EVIDENCE" },
  rca: { status: "INCONCLUSIVE" },
  postmortem: { status: "REVIEW_REQUIRED" },
  projected_at: "2026-12-13T06:00:00Z",
  handoff: {
    checks: ["RECONCILE_EFFECT", "RESTORE_TELEMETRY", "OVERDUE_FOLLOW_UP"],
    actions: [{
      work_id: "child-1", action_id: "act-2", name: "deployment.scale",
      state: "EFFECT_UNKNOWN", check: "RECONCILE_EFFECT",
    }],
    follow_ups: [{
      work_id: "follow-1", title: "Restore the west-region probe", owner: "search-oncall",
      due: "2026-12-13T04:00:00Z", overdue: true, status: "ACTIVE",
    }],
  },
};

describe("Incident handoff", () => {
  it("keeps the two sides of a diagnosis together and only assigns the displayed follow-up", async () => {
    const command = vi.fn(async () => ({ status: "ACTIVE" }));
    const record = { source: "metric", state: "valid", captured_at: incidentSnapshot.projected_at };
    const incident = {
      ...incidentSnapshot,
      rca: { status: "CONTESTED", candidates: [{
        work_id: "rca-work", hypothesis_key: "hyp", statement: "Bad release", verdict: "CONTESTED",
        supporting: [{ ...record, id: "a", summary: "West regressed" }],
        refuting: [{ ...record, id: "b", summary: "East stable", expires_at: "2026-12-13T07:00:00Z" }],
        gaps: ["conflicting_evidence"], next_checks: ["Compare regions"],
        read_only_checks: [{ tool: "trace.rpc_latency", planned_at: incidentSnapshot.projected_at }],
      }] },
      remediation: { total: 3, accepted: 2 },
      handoff: { ...incidentSnapshot.handoff, follow_ups: [{
        ...incidentSnapshot.handoff.follow_ups[0], version: 9, generation: 4, needs_assignment: true,
      }] },
    };
    installMockBridge({
      ListWorks: async () => ({ items: [handoverWork] }),
      WorkView: async () => ({ work: handoverWork, view: { incident } }),
      WorkCommand: command,
    });
    renderWithProviders(<ConnectionContext.Provider value={connection}><WorksInbox /></ConnectionContext.Provider>);
    expect(await screen.findByText("Bad release")).toBeInTheDocument();
    for (const text of ["West regressed", "East stable", "Compare regions", "trace.rpc_latency", "2 / 3", "No expiry specified"]) {
      expect(screen.getByText(text)).toBeInTheDocument();
    }
    expect(command).not.toHaveBeenCalled();
    fireEvent.change(screen.getByLabelText("New owner"), { target: { value: "ops" } });
    const due = "2099-06-02T12:00";
    fireEvent.change(screen.getByLabelText("New deadline"), { target: { value: due } });
    fireEvent.click(screen.getByRole("button", { name: "Reassign" }));
    await waitFor(() => expect(command).toHaveBeenCalledWith("follow-1", "reassign", {
      assignment: { generation: 4, owner: "ops", due: new Date(due).toISOString() },
    }, 9, ""));
    expect(() => parseWorkView({ work: handoverWork, view: { incident: {
      ...incident, rca: { status: "CONTESTED", candidates: [{ statement: "Missing identity" }] },
    } } })).toThrow();
  });


  it("allows only receipt reconciliation on a closed incident", async () => {
    const command = vi.fn(async () => ({ status: "APPLIED" }));
    const work = { ...handoverWork, status: "FAILED", version: 8 };
    const duty = {
      generation: 3, escalate_to: "oncall", roles: {},
      notice: { id: "receipt-1", status: "unknown", body: "Service impaired.", author: "bob", attempts: 2 },
    };
    const incident = { ...incidentSnapshot, duty };
    installMockBridge({
      ListWorks: async () => ({ items: [work] }),
      WorkView: async () => ({ work, view: { work, incident } }),
      WorkCommand: command,
    });
    renderWithProviders(<ConnectionContext.Provider value={connection}><WorksInbox /></ConnectionContext.Provider>);
    fireEvent.click(await screen.findByRole("button", { name: "Confirm delivery" }));
    await waitFor(() => expect(command).toHaveBeenCalledWith(work.id, "incident", {
      incident: { operation: "resolve_notice", generation: 3, ref: "receipt-1", resolution: "delivered" },
    }, 8, ""));
  });

  it("accepts only the offer in the selected duty snapshot", async () => {
    const command = vi.fn(async () => ({ status: "APPLIED" }));
    const work = { ...handoverWork, version: 7 };
    const duty = {
      generation: 3, severity: "SEV2", escalate_to: "oncall",
      roles: { commander: { owner: "bob", since: incidentSnapshot.projected_at, to: "alice", offer_id: "offer-1", deadline: incidentSnapshot.projected_at } },
      notice: { id: "draft-1", status: "draft", body: "Service impaired.", author: "bob", attempts: 0 },
    };
    const incident = { ...incidentSnapshot, duty };
    installMockBridge({
      ListWorks: async () => ({ items: [work] }),
      WorkView: async () => ({ work, view: { work, incident } }),
      WorkCommand: command,
    });
    renderWithProviders(<ConnectionContext.Provider value={connection}><WorksInbox /></ConnectionContext.Provider>);
    expect(await screen.findByText("SEV2")).toBeInTheDocument();
    expect(screen.getByText("Service impaired.")).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Review publication" }));
    expect(command).not.toHaveBeenCalled();
    fireEvent.click(screen.getByRole("button", { name: "Accept handoff" }));
    await waitFor(() => expect(command).toHaveBeenCalledWith(work.id, "incident", {
      incident: { operation: "accept", generation: 3, role: "commander", ref: "offer-1" },
    }, 7, ""));
    expect(() => parseWorkView({ work, view: { work, incident: { ...incident, duty: { ...duty, generation: 2 } } } })).toThrow();
  });

  it("presents a read-only incident handoff in the selected language", async () => {
    installMockBridge({
      ListWorks: async () => ({ items: [handoverWork] }),
      WorkView: async () => ({ work: handoverWork, view: { incident: incidentSnapshot } }),
    });
    renderWithProviders(
      <ConnectionContext.Provider value={connection}>
        <WorksInbox />
      </ConnectionContext.Provider>,
      { locale: "zh" },
    );
    expect(await screen.findByText("值班交接")).toBeInTheDocument();
    expect(screen.getByText("证据不足")).toBeInTheDocument();
    expect(screen.getByText(/核实未知操作结果/)).toBeInTheDocument();
    expect(screen.getByText(/search-oncall/)).toBeInTheDocument();
    expect(screen.getByText(/act-2/)).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "批准" })).toBeNull();
  });

  it("flags partial history and refreshes the snapshot without dispatching actions", async () => {
    const snapshot = { ...incidentSnapshot, handoff: { checks: [], incomplete: true } };
    const workView = vi.fn(async () => ({ work: handoverWork, view: { incident: snapshot } }));
    installMockBridge({
      ListWorks: async () => ({ items: [handoverWork] }),
      WorkView: workView,
    });
    renderWithProviders(
      <ConnectionContext.Provider value={connection}>
        <WorksInbox />
      </ConnectionContext.Provider>,
    );
    expect(await screen.findByText(/Partial results/)).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Refresh" }));
    await waitFor(() => expect(workView).toHaveBeenCalledTimes(2));
  });

  it("uses the Work version read with the handoff", () => {
    const work = { ...handoverWork, status: "ACTIVE", version: 7 };
    const detail = parseWorkView({
      work: { ...handoverWork, version: 6 },
      view: { work, incident: incidentSnapshot },
    });
    expect(detail.work.version).toBe(7);
    expect(detail.work.status).toBe("ACTIVE");
  });

  it("rejects a handoff snapshot older than the initial work read", () => {
    for (const work of [{ ...handoverWork, generation: 4 }, { ...handoverWork, version: 8 }]) {
      expect(() => parseWorkView({
        work, view: { work: { ...handoverWork, version: 7 }, incident: incidentSnapshot },
      })).toThrow();
    }
  });

  it("rejects mismatched handoffs and supports older views", () => {
    for (const patch of [{ generation: 1 }, { work_id: "wrong" }, { handoff: { checks: 42 } }]) {
      expect(() => parseWorkView({
        work: handoverWork, view: { incident: { ...incidentSnapshot, ...patch } },
      })).toThrow();
    }
    expect(() => parseWorkView({
      work: handoverWork, view: { incident: { work_id: handoverWork.id } },
    })).not.toThrow();
  });
});
