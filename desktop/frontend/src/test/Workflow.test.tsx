import { fireEvent, screen, waitFor } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import { bridge } from "../bridge/bridge";
import type { AppBridge } from "../bridge/types";
import { RunView } from "../features/agent-run/RunView";
import { ConnectionContext, type ConnectionContextValue } from "../features/connect/ConnectionContext";
import { WorksInbox } from "../features/works/WorksInbox";
import { installMockBridge } from "./bridge";
import { makeActionBlock, projectionEnvelope, testRunID, testSettings, testWhoami } from "./fixtures";
import { renderWithProviders } from "./render";

const connection: ConnectionContextValue = {
  settings: testSettings,
  whoami: testWhoami,
  mode: "remote",
  offline: false,
  scope: "test",
  lastSyncedAt: undefined,
  reconnect: async () => undefined,
  refreshHealth: vi.fn() as ConnectionContextValue["refreshHealth"],
};
const work = { id: "work-a", status: "WAITING", title: "Checkout", version: 4, generation: 2 };
const action = { id: "a", state: "EFFECT_UNKNOWN", action_name: "scale", target_ref: "checkout", risk: "R2" };

function openWork(data: Record<string, unknown>, api: Partial<AppBridge> = {}, roles = testWhoami.roles) {
  installMockBridge({
    ListWorks: async () => ({ items: [work] }),
    WorkView: async () => ({ work, ...data }),
    ...api,
  });
  return renderWithProviders(
    <ConnectionContext.Provider value={{ ...connection, whoami: { ...testWhoami, roles } }}>
      <WorksInbox />
    </ConnectionContext.Provider>,
  );
}

describe("Read-only Work inspection", () => {
  const owner = { work_id: work.id, generation: 2, stage_id: "investigate" };
  const events = [{
    type: "work.runs_started", work_id: work.id, work_seq: 3, occurred_at: "2026-12-29T01:00:00Z",
    payload: { stage_id: "investigate", runs: [{ run_id: testRunID }] },
  }];
  function snapshot(workOwner = owner) {
    return {
      run_id: testRunID, version: 8, work_owner: workOwner, partial: false,
      plan: { generation: 0, nodes: [
        { id: "read", kind: "tool", status: "SUCCEEDED", next: ["decide"] },
        { id: "decide", kind: "agent", status: "SUCCEEDED" },
      ] },
      steps: [0, 1].map(seq => ({
        seq, kind: "tool", name: "lookup", node: seq ? "decide" : "read", status: "SUCCEEDED",
        updated_at: "2026-12-29T01:00:00Z", snapshot: "s" + seq, recorded: true,
        calls: [{ name: "lookup", ref: "obs:step" + seq, outcome: "ok", window: "unknown",
          previous: seq ? "obs:step0" : undefined,
          changes: seq ? [{ path: "/labels/service", kind: "changed" }] : undefined }],
        input: { name: "lookup", args: { private: "secret-" + seq } }, output: { value: "private-result" },
        models: seq ? [{
          alias: "primary", status: "SUCCEEDED", selected: true,
          attempts: [{ attempt_no: 1, endpoint: "ep", model: "model-a", status: "SUCCEEDED", usage: "UNKNOWN" }],
          context: { estimate: 1200, initial: 4500, window: 2000, section_tokens: { A: 50, C: 1000 }, epoch: 1,
            retention: [{ ref: "obs:step0", original: 500, kept: 10, reason: "observation_limit" }] },
        }] : [],
        approvals: seq ? [{ id: "approval-2", status: "APPROVED", risk: "R2", required: 1, created_at: "2026-12-29T01:00:00Z" }] : [],
        receipts: seq ? [{ event: "effect.confirmed", event_seq: 8, at: "2026-12-29T01:00:00Z" }] : [],
      })),
    };
  }

  it("opens only on demand and keeps arguments, output and writes outside the view", async () => {
    const inspect = vi.fn(async () => snapshot());
    const save = vi.fn(async () => "sha256:" + "a".repeat(64));
    const rawView = vi.fn(async () => ({}));
    openWork({ events }, { InspectRun: inspect, RunView: rawView, ExportFork: save });
    const button = await screen.findByRole("button", { name: "Inspect run" });
    expect(inspect).not.toHaveBeenCalled();
    fireEvent.click(button);
    expect(await screen.findByText("Arguments changed")).toBeInTheDocument();
    expect(inspect).toHaveBeenCalledWith(testRunID, "work-a", 2, "investigate");
    expect(rawView).not.toHaveBeenCalled();
    expect(screen.getByText(/labels\/service/)).toBeInTheDocument();
    expect(screen.getByText(/10 \/ 500/)).toBeInTheDocument();
    expect(screen.getByText(/APPROVED/)).toBeInTheDocument();
    expect(screen.getByText(/effect.confirmed/)).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Export redacted fork" }));
    await waitFor(() => expect(save).toHaveBeenCalledWith(testRunID, "work-a", 2, "investigate", 8, 1));
    expect(await screen.findByText(/sha256:/)).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Plan node read" }));
    expect(screen.queryByText("Arguments changed")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Plan node decide" }));
    expect(screen.getByText(/model-a/)).toBeInTheDocument();
    expect(screen.getByText(/Unmetered attempts/)).toBeInTheDocument();
    expect(screen.queryByText(/secret-|private-result|Submit input/)).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Previous step" }));
    expect(screen.queryByText("Arguments changed")).toBeNull();
    expect(screen.getByRole("button", { name: "Previous step" })).toBeDisabled();
  });

  it("opens a plan execution and keeps unresolved approvals outside fork exports", async () => {
    const parent = snapshot();
    const inspect = vi.fn(async (id: string) => id === testRunID ? {
      ...parent, plan: { generation: 2, nodes: [{ id: "tool", kind: "agent", status: "SUCCEEDED",
        executions: [{ child_run_id: "child", attempt: 2, status: "SUCCEEDED" }] }] },
    } : { ...parent, run_id: id, plan: undefined, steps: [{
      seq: 0, name: "tool", kind: "tool", status: "UNKNOWN", fork_gap: "uncommitted_step",
      updated_at: "2026-12-29T01:00:00Z", recorded: false,
    }] });
    openWork({ events }, { InspectRun: inspect });
    fireEvent.click(await screen.findByRole("button", { name: "Inspect run" }));
    fireEvent.click(await screen.findByRole("button", { name: /Child run.*2/ }));
    expect(await screen.findByText(/Cannot reproduce/)).toBeInTheDocument();
    expect(inspect).toHaveBeenCalledWith("child", "work-a", 2, "investigate");
    expect(screen.getByRole("button", { name: "Export redacted fork" })).toBeDisabled();
    fireEvent.click(screen.getByRole("button", { name: "Parent run" }));
    expect(await screen.findByText("Arguments changed")).toBeInTheDocument();
  });

  it("shows the generation's Work action and distinguishes a simulated receipt", async () => {
    openWork({ events, actions: [
      { id: "same", work_id: "work-a", generation: 2, stage_id: "mitigate", run_id: testRunID,
        action_name: "deploy", state: "APPLIED", target_ref: "api", risk: "R2", dispatch_class: "simulated", dry_run: true,
        approvals: [{ decision: "approve", approver_id: "operator" }] },
      { id: "old", work_id: "work-a", generation: 1, stage_id: "mitigate", run_id: testRunID,
        action_name: "deploy", state: "APPLIED", target_ref: "api", risk: "R2", dispatch_class: "confirmed_applied" },
    ] }, { InspectRun: async () => snapshot() });
    fireEvent.click(await screen.findByRole("button", { name: "Inspect run" }));
    expect(await screen.findByText(/Simulated dispatch/)).toBeInTheDocument();
    expect(screen.queryByText(/confirmed_applied/)).toBeNull();
  });

  it.each([{ generation: 1 }, { work_id: "other" }, { stage_id: "wrong" }])(
    "rejects a mismatched binding %j", async (patch) => {
      openWork({ events }, { InspectRun: async () => snapshot({ ...owner, ...patch }) });
      fireEvent.click(await screen.findByRole("button", { name: "Inspect run" }));
      expect(await screen.findByText("Run details unavailable for this Work and generation.")).toBeInTheDocument();
      expect(screen.queryByText(/model-a/)).toBeNull();
    },
  );
});

describe("Work lifecycle", () => {
  it("confirms a waiting verification with the observed version and accepts a Work response", async () => {
    const command = vi.fn(async () => ({ ...work, status: "ACTIVE", version: 5 }));
    openWork(
      { view: { controls: ["pause", "wake"], stages: [{ id: "check", type: "verify", status: "current" }] } },
      { WorkCommand: command },
    );
    fireEvent.click(await screen.findByRole("button", { name: "Confirm outcome" }));
    expect(command).not.toHaveBeenCalled();
    fireEvent.change(screen.getByLabelText("What did you check?"), { target: { value: "p99 normal" } });
    fireEvent.click(screen.getByRole("button", { name: "Confirm" }));
    await waitFor(() =>
      expect(command).toHaveBeenCalledWith(
        work.id,
        "confirm",
        { verdict: "satisfied", comment: "p99 normal" },
        4,
        "",
      ),
    );
    expect(screen.queryByText("Work command failed.")).not.toBeInTheDocument();
  });

  it("accepts the updated Work only when its identity and version match the request", async () => {
    const command = vi
      .fn()
      .mockResolvedValueOnce({ ...work, version: 5 })
      .mockResolvedValueOnce({ ...work, version: 4, id: "other" })
      .mockResolvedValueOnce({ ...work, version: 3 });
    installMockBridge({ WorkCommand: command });
    for (const status of ["APPLIED", "UNKNOWN", "UNKNOWN"]) {
      expect((await bridge.workCommand(work.id, "pause", 4)).status).toBe(status);
    }
  });

  it("changes scheduling priority with the confirmed reason and version", async () => {
    const command = vi.fn(async () => ({ ...work, version: 5 }));
    openWork({ view: { controls: ["wake"] } }, { WorkCommand: command });
    fireEvent.click(await screen.findByRole("button", { name: "Escalate to mitigation" }));
    expect(command).not.toHaveBeenCalled();
    fireEvent.change(screen.getByLabelText("Reason"), { target: { value: "budget exhausted" } });
    fireEvent.click(screen.getByRole("button", { name: "Confirm" }));
    await waitFor(() =>
      expect(command).toHaveBeenCalledWith(
        work.id,
        "set_queue",
        { queue: "critical-mitigation" },
        work.version,
        "budget exhausted",
      ),
    );
  });

  it("withholds decisions on mismatched action intents and separates inspection from approval", async () => {
    openWork(
      {
        actions: [action, { ...action, id: "request", state: "WAITING_APPROVAL", intent_hash: "hash-a" }],
        approval_cards: { request: { action_id: "request", intent_hash: "hash-b" } },
      },
      {},
      ["approver"],
    );
    expect(await screen.findByRole("button", { name: "Mark not applied" })).toBeEnabled();
    expect(screen.queryByRole("button", { name: /Inspect again|Approve|Reject/ })).toBeNull();
    expect(screen.getByText(/This approval changed/)).toBeInTheDocument();
  });

  it.each([undefined, { generation: 1 }, { state: "READY" }, { expires_at: "2020-01-01T00:00:00Z" }])(
    "withholds approval if the card is missing, outdated or expired (%j)",
    async (change) => {
      openWork({
        actions: [{ ...action, state: "WAITING_APPROVAL", intent_hash: "hash-a" }],
        approval_cards: change && { a: { action_id: "a", intent_hash: "hash-a", ...change } },
      });
      expect(await screen.findByText("scale")).toBeInTheDocument();
      expect(screen.queryByRole("button", { name: /Approve|Reject/ })).toBeNull();
    },
  );

  it("inspects an unresolved effect without dispatching or resolving it and requires a manual finding", async () => {
    const resolve = vi.fn(async () => ({ id: "a", state: "APPLIED" }));
    const inspect = vi.fn(async () => ({ id: "a", state: "EFFECT_UNKNOWN" }));
    openWork({ actions: [action] }, { ReconcileAction: inspect, ResolveAction: resolve });
    fireEvent.click(await screen.findByRole("button", { name: "Inspect again" }));
    await waitFor(() => expect(inspect).toHaveBeenCalledWith("a"));
    expect(resolve).not.toHaveBeenCalled();
    await waitFor(() => expect(screen.getByRole("button", { name: "Mark applied" })).toBeEnabled());
    fireEvent.click(screen.getByRole("button", { name: "Mark applied" }));
    const submit = screen.getByRole("button", { name: "Record" });
    expect(submit).toBeDisabled();
    fireEvent.change(screen.getByLabelText("What did you check?"), { target: { value: "3 ready replicas" } });
    fireEvent.click(submit);
    await waitFor(() => expect(resolve).toHaveBeenCalledWith("a", true, "3 ready replicas"));
  });

  it("keeps the timeline, hypothesis and scorecard available to a viewer without mutation controls", async () => {
    const event = {
      type: "work.event_attached",
      occurred_at: "2026-11-12T12:00:00Z",
      payload: { type: "latency" },
    };
    openWork(
      {
        view: { controls: ["pause", "cancel"] },
        actions: [action],
        events: [event, event],
        hypotheses: [{ status: "CHALLENGED", statement: "Queue contention", refuting_evidence_refs: ["e2"] }],
        evaluation: {
          pass: false,
          failed_gates: ["unresolved_effects"],
          actions_applied: 0,
          actions_proposed: 2,
        },
        outcomes: [
          {
            verdict: "INCONCLUSIVE",
            evaluated_at: event.occurred_at,
            objectives: [{ id: "latency-p99", value: 0, verdict: "INCONCLUSIVE" }],
          },
        ],
      },
      {},
      ["viewer"],
    );
    expect(await screen.findByText("Queue contention")).toBeInTheDocument();
    for (const text of ["latency-p99", "Scorecard", "unresolved_effects", "Timeline", "×2"]) {
      expect(screen.getByText(text)).toBeInTheDocument();
    }
    expect(screen.queryByRole("button", { name: /Pause|Cancel Work|Inspect again|Mark applied/ })).toBeNull();
  });

  it("reads safe Markdown and opens a newly created postmortem outside the current list", async () => {
    const create = vi.fn(async () => ({ id: "review" }));
    openWork(
      {},
      {
        WorkView: async (id) => ({
          work: id === "review" ? { ...work, id, title: "Review findings" } : { ...work, status: "FAILED" },
        }),
        WorkPostmortem: async () => "## Summary\nLatency improved",
        CreatePostmortem: create,
      },
    );
    fireEvent.click(await screen.findByRole("button", { name: "Postmortem" }));
    expect(await screen.findByRole("heading", { name: "Summary" })).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Open postmortem Work" }));
    expect(await screen.findByText("Review findings")).toBeInTheDocument();
    expect(create).toHaveBeenCalledWith(work.id);
    expect(screen.queryByText("Latency improved")).toBeNull();
  });
});

function openRun(
  status: string,
  extra: Record<string, unknown>,
  api: Partial<AppBridge> = {},
  blocks: unknown[] = [],
) {
  installMockBridge({
    GetRunProjection: async () => projectionEnvelope(blocks, { status }),
    RunView: async () => ({ run: { run: { id: testRunID, version: 4, status } }, ...extra }),
    ...api,
  });
  return renderWithProviders(
    <ConnectionContext.Provider value={connection}>
      <RunView runId={testRunID} scope="test" offline={false} />
    </ConnectionContext.Provider>,
  );
}

describe("Run workflows", () => {
  it("submits structured input with a version, retaining it when the server rejects it", async () => {
    const input = vi.fn(async () => ({ status: "REJECTED", reject_reason: "step changed" }));
    openRun(
      "WAITING_INPUT",
      {
        flow: {
          current_node: "human",
          status: "WAITING_INPUT",
          state: { nodes: { human: { status: "WAITING_INPUT" } } },
          nodes: [{ node_id: "human", node_type: "input", status: "WAITING_INPUT" }],
        },
      },
      { ProvideInput: input },
    );
    const field = await screen.findByRole("textbox", { name: "Step input" });
    expect(screen.getByRole("button", { name: "Submit input" })).toBeDisabled();
    fireEvent.change(field, { target: { value: '{"ready":false}' } });
    fireEvent.keyDown(field, { key: "Enter", ctrlKey: true });
    await waitFor(() => expect(input).toHaveBeenCalledWith(testRunID, 4, { ready: false }));
    expect(await screen.findByText(/step changed/)).toBeInTheDocument();
    expect(field).toHaveValue('{"ready":false}');
  });

  it("keeps a stale flow input read-only and hides unrelated review actions", async () => {
    const provide = vi.fn();
    openRun(
      "WAITING_INPUT",
      { run: { run: { id: testRunID, version: 3, status: "WAITING_INPUT" } } },
      { ProvideInput: provide },
      [makeActionBlock({ tool_name: "plan.review", target: "plan:unrelated" })],
    );
    expect(await screen.findByRole("textbox", { name: "Step input" })).toBeDisabled();
    expect(screen.queryByRole("button", { name: "Approve" })).toBeNull();
    expect(provide).not.toHaveBeenCalled();
  });

  it("passes plain text without inventing JSON and prevents duplicate input submissions", async () => {
    const input = vi.fn(async () => ({ status: "PENDING" }));
    openRun("WAITING_INPUT", {}, { ProvideInput: input });
    fireEvent.change(await screen.findByRole("textbox", { name: "Step input" }), {
      target: { value: " inspect p99 " },
    });
    fireEvent.click(screen.getByRole("button", { name: "Submit input" }));
    expect(await screen.findByText(/Command accepted/)).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Submit input" })).toBeDisabled();
    expect(input).toHaveBeenCalledExactlyOnceWith(testRunID, 4, "inspect p99");
  });

  it("loads an earlier run trace only on demand and links capability references", async () => {
    const read = vi.fn(async () => ({
      run: { run: { id: testRunID, version: 4, status: "COMPLETED" } },
      steps: {
        steps: [
          {
            id: "s1",
            seq: 1,
            kind: "tool",
            status: "SUCCEEDED",
            executor_name: "metrics.read",
            capabilities: [{ ref: "tool:metrics.read", role: "used" }],
          },
        ],
      },
    }));
    openRun("COMPLETED", {}, { RunView: read });
    const open = await screen.findByRole("button", { name: /Plan, flow and trace/ });
    expect(read).not.toHaveBeenCalled();
    fireEvent.click(open);
    fireEvent.click(await screen.findByText("1 steps"));
    expect(await screen.findByRole("button", { name: /tool:metrics.read/ })).toBeVisible();
    expect(read).toHaveBeenCalledTimes(1);
  });

  it("shows flow approvals and never reports a pending decision as approved", async () => {
    const command = vi.fn(async () => ({ status: "PENDING" }));
    openRun(
      "WAITING_APPROVAL",
      {
        flow: {
          status: "WAITING_APPROVAL",
          state: {
            nodes: {
              verify: { status: "WAITING_APPROVAL" },
            },
          },
        },
      },
      { Command: command },
      [makeActionBlock({ tool_name: "flow.approval", target: "verify" })],
    );
    expect(await screen.findByText("Flow approval")).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Approve" }));
    fireEvent.click(screen.getByRole("button", { name: "Confirm approval" }));
    expect(await screen.findByText(/Command accepted/)).toBeVisible();
    expect(screen.queryByText(/Approved by the server/)).toBeNull();
    expect(screen.queryByRole("button", { name: "Approve" })).toBeNull();
  });

  it("shows the review artifact and binds a single approval to the projection hash", async () => {
    const command = vi.fn(async () => ({ status: "REJECTED", reject_reason: "policy changed" }));
    openRun(
      "WAITING_APPROVAL",
      {
        steps: {
          steps: [
            {
              id: "plan-review",
              kind: "plan_review",
              status: "WAITING_APPROVAL",
              input: {
                mode: "flow",
                plan_hash: "sha256:plan",
                rationale: "Check the canary",
                flow: { nodes: [{ id: "lookup" }] },
                analysis: { highest_risk: "R2", findings: [{ severity: "warning", message: "Near budget" }] },
              },
            },
          ],
        },
      },
      { Command: command },
      [makeActionBlock({ tool_name: "plan.review", target: "plan:plan" })],
    );
    expect(await screen.findByText("Check the canary")).toBeVisible();
    expect(screen.getByText(/Near budget/)).toBeVisible();
    fireEvent.click(screen.getByRole("button", { name: "Approve" }));
    fireEvent.click(screen.getByRole("button", { name: "Confirm approval" }));
    await waitFor(() =>
      expect(command).toHaveBeenCalledWith(
        testRunID,
        expect.objectContaining({
          type: "approve_tool",
          expected_version: 4,
          payload: { approval_request_id: "approval-1", action_hash: "sha256:abc123" },
        }),
      ),
    );
    expect(await screen.findByText(/policy changed/)).toBeInTheDocument();
    expect(screen.queryByText(/Approved by the server/)).toBeNull();
  });
});
