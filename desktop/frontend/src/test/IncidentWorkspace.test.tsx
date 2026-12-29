import { fireEvent, screen, within } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import { parseWorkView } from "../bridge/schemas";
import { ConnectionContext, type ConnectionContextValue } from "../features/connect/ConnectionContext";
import { WorksInbox } from "../features/works/WorksInbox";
import { installMockBridge } from "./bridge";
import { testSettings, testWhoami } from "./fixtures";
import { renderWithProviders } from "./render";

const work = { id: "incident-3", generation: 3, kind: "incident", status: "ACTIVE", title: "Decode queue", version: 9 };
const at = "2026-12-10T01:00:20Z";
const start = "2026-12-10T01:00:10Z";
const incident = {
  work_id: work.id, generation: 3, projected_at: at,
  recovery: { status: "STABILIZING", outcome: {
    work_id: "mitigation-3", evaluation_id: "check-1", evaluated_at: at, verdict: "INCONCLUSIVE",
    raw_verdict: "SATISFIED", satisfied_since: start, reasons: ["Window incomplete"],
  } },
  rca: {
    status: "CONTESTED", candidates: [
      {
        work_id: "investigation-3", hypothesis_key: "queue", statement: "Batch queue backed up",
        supporting: [{ id: "obs-a", source: "metrics", state: "valid", summary: "Batch backlog",
          captured_at: at, occurred_from: start, occurred_to: at, relation: "correlates" }],
        refuting: [{ id: "obs-b", source: "traces", state: "expired", summary: "Fast traces", captured_at: start }],
        gaps: ["independent_support"], truncated: true,
      },
      { work_id: work.id, hypothesis_key: "network", statement: "Router failed", gaps: ["missing_or_superseded"] },
    ],
  },
  postmortem: { status: "NOT_STARTED" }, handoff: { checks: ["VERIFY_RECOVERY"] },
};
const connection: ConnectionContextValue = {
  settings: testSettings, whoami: { ...testWhoami, roles: ["viewer"] }, scope: "read-only", mode: "local",
  offline: false, lastSyncedAt: undefined, reconnect: async () => undefined, refreshHealth: vi.fn(),
};

function open(data: Record<string, unknown>, locale: "en" | "zh" = "en") {
  const command = vi.fn();
  installMockBridge({
    ListWorks: async () => ({ items: [work] }),
    WorkView: async () => ({ work, view: { incident }, ...data }),
    WorkCommand: command,
  });
  renderWithProviders(<ConnectionContext.Provider value={connection}><WorksInbox /></ConnectionContext.Provider>, { locale });
  return command;
}

describe("Incident workspace", () => {
  it("shows current owners and outstanding checks without transferring duty to a pending recipient", async () => {
    open({ view: { incident: { ...incident, duty: { generation: 3, escalate_to: "lead", roles: {
      commander: { owner: "alpha", since: start, to: "beta", deadline: at, offer_id: "handover-1" },
    } } } } });
    const summary = within(await screen.findByRole("group", { name: "Current response" }));
    expect(summary.getByText(/alpha/)).toBeInTheDocument();
    expect(summary.queryByText(/beta/)).toBeNull();
    expect(summary.getByText("Stabilizing")).toBeInTheDocument();
    expect(summary.getByText("Outstanding checks").nextElementSibling).toHaveTextContent("1");
  });
  it("keeps live recovery, attributed changes and causal knowledge independent", async () => {
    open({ experience: { work_id: work.id, generation: 3, attribution: {
      change_effect: "APPLIED", user_recovery: "PARTIAL_MITIGATION", root_cause: "CONTESTED",
      actions: [
        { action_id: "scale", change_effect: "APPLIED", contribution: "UNIDENTIFIABLE" },
        { action_id: "rollback", change_effect: "NOT_APPLIED", contribution: "NO_CLEAR_BENEFIT", reasons: ["No dispatch"] },
      ],
    } } });
    const recovery = within(await screen.findByRole("region", { name: "Recovery check" }));
    for (const token of ["mitigation-3", "check-1", "INCONCLUSIVE", "SATISFIED", "Window incomplete"]) {
      expect(recovery.getByText(token)).toBeInTheDocument();
    }
    expect(screen.getByText("Stabilizing")).toBeInTheDocument();
    expect(screen.getByText("Conflicting evidence")).toBeInTheDocument();
    expect(screen.queryByText("Recovered")).toBeNull();
    for (const text of ["UNIDENTIFIABLE", "NO_CLEAR_BENEFIT", "rollback", "No dispatch"]) {
      expect(screen.getByText(text)).toBeInTheDocument();
    }
  });

  it.each([{ work_id: "wrong", generation: 3 }, { work_id: work.id, generation: 2 }])(
    "discards attribution from a different incident or generation (%j)", (stale) => {
      const parsed = parseWorkView({
        work, view: { incident },
        experience: { ...stale, attribution: { change_effect: "APPLIED", user_recovery: "RECOVERED", root_cause: "CONFIRMED" } },
      });
      expect(parsed.attribution).toBeUndefined();
      expect(parsed.history?.partial).toBe(true);
    },
  );

  it("searches by source without losing counterevidence, quality, observed time or gaps", async () => {
    const command = open({}, "zh");
    const filter = await screen.findByRole("searchbox", { name: "搜索假设或证据" });
    fireEvent.change(filter, { target: { value: "METRICS" } });
    expect(screen.queryByText("Router failed")).toBeNull();
    for (const text of ["Batch backlog", "Fast traces", "已过期", "缺少独立支持", "仅相关"]) {
      expect(screen.getByText(text)).toBeInTheDocument();
    }
    expect(screen.getByLabelText("观测区间").querySelector("time")).toHaveAttribute("datetime", start);
    fireEvent.change(filter, { target: { value: "obs-b" } });
    expect(screen.getByText("Batch backlog")).toBeInTheDocument();
    fireEvent.change(filter, { target: { value: "unknown" } });
    expect(screen.getByText("没有匹配的假设")).toBeInTheDocument();
    expect(command).not.toHaveBeenCalled();
  });

  it("orders events by instant and sequence, retains distinct decisions and filters by action ID", async () => {
    const command = open({
      events: [
        { type: "work.started", work_seq: 2, occurred_at: start },
        { type: "work.created", work_seq: 1, occurred_at: start },
        { type: "work.action_executed", work_seq: 3, occurred_at: at, payload: { action_id: "s1", state: "APPLIED", args: "secret-value" } },
        { type: "action.state_changed", work_seq: 4, occurred_at: at, payload: { action_id: "s2", state: "APPLIED" } },
        { type: "work.created", work_id: "different-work", occurred_at: at },
      ],
      outcomes: [
        { id: "eval-2", evaluated_at: "2026-12-10T02:00:16+01:00", verdict: "INCONCLUSIVE", generation: 3 },
        { id: "eval-1", evaluated_at: "2026-12-10T01:00:15Z", verdict: "INCONCLUSIVE", generation: 3 },
      ],
    });
    const timeline = within(await screen.findByRole("region", { name: "Timeline" }));
    const rows = timeline.getAllByRole("listitem").map((node) => node.textContent);
    expect(rows).toEqual(["Work created", "Work started", "eval-1", "eval-2", "s1", "s2"].map((s) => expect.stringContaining(s)));
    expect(timeline.queryByText(/secret-value/)).toBeNull();
    fireEvent.change(timeline.getByRole("combobox", { name: "Event category" }), { target: { value: "actions" } });
    expect(timeline.getAllByRole("listitem")).toHaveLength(2);
    fireEvent.change(timeline.getByRole("searchbox"), { target: { value: "S2" } });
    expect(timeline.getAllByRole("listitem")).toHaveLength(1);
    expect(timeline.getByRole("listitem")).toHaveTextContent("s2");
    expect(command).not.toHaveBeenCalled();
  });

  it("flags a full event page and searches beyond the initially rendered rows", async () => {
    open({ events: Array.from({ length: 500 }, (_, i) => ({
      type: "work.started", event_id: `ev-${i + 1}`, work_seq: i + 1, occurred_at: at,
    })) });
    fireEvent.click(await screen.findByRole("button", { name: "Timeline" }));
    const region = screen.getByRole("region", { name: "Timeline" });
    expect(region).toHaveFocus();
    const timeline = within(region);
    expect(timeline.getByText(/History may be incomplete/)).toBeInTheDocument();
    expect(timeline.getAllByRole("listitem")).toHaveLength(40);
    fireEvent.click(timeline.getByRole("button", { name: "Show more events" }));
    expect(timeline.getAllByRole("listitem")).toHaveLength(80);
    fireEvent.change(timeline.getByRole("searchbox"), { target: { value: "ev-500" } });
    expect(timeline.getByRole("listitem")).toHaveTextContent("ev-500");
  });

  it("reports unavailable history while retaining dispatch evidence and muted partial judgments", async () => {
    open({ errors: { events: "unavailable" }, actions: [{ id: "scale-7", state: "DISPATCHED", risk: "R1", dispatched_at: at }],
      hypotheses: [{ statement: "Gateway", status: "CHALLENGED", supporting_evidence_refs: ["ref-a"], refuting_evidence_refs: ["ref-b"] }],
      evaluation: { pass: true, supported_conclusions: 0, grounded_conclusions: 0 } });
    const timeline = within(await screen.findByRole("region", { name: "Timeline" }));
    expect(timeline.getByText("Work events are unavailable.")).toBeInTheDocument();
    expect(timeline.getByRole("listitem")).toHaveTextContent("scale-7");
    expect(screen.queryByText("100%")).toBeNull();
    expect(screen.getByText("ref-a")).toBeInTheDocument();
    expect(screen.getByText("ref-b")).toBeInTheDocument();
  });
});
