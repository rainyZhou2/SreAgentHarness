package action_test

import (
	"context"
	"encoding/json"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/policy"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/work"
)

type delegatedApprovalExec struct {
	mu          sync.Mutex
	phase       string
	applied     bool
	cancelled   bool
	execCalls   int
	cancelCalls int
}

func (e *delegatedApprovalExec) Descriptor() action.Descriptor {
	return action.Descriptor{
		Name:            "kubesentinel.deployment.scale_out",
		Version:         "v1",
		ResourceKinds:   []string{"deployment"},
		Risk:            domain.RiskR1,
		IdempotencyMode: action.IdemNative,
		BlastRadius:     "single_resource",
	}
}

func (e *delegatedApprovalExec) Preflight(_ context.Context, _ action.Plan) (action.PreflightResult, error) {
	return action.PreflightResult{Allowed: true, TargetVersion: "7"}, nil
}

func (e *delegatedApprovalExec) Execute(_ context.Context, _ action.Plan, _ string) (json.RawMessage, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.execCalls++
	receipt, _ := json.Marshal(map[string]any{"action_request": "prod/harness-req-1", "phase": e.phase})
	return nil, &action.ExternalApprovalPendingError{
		Provider:    "kubesentinel",
		RequestRef:  "prod/harness-req-1",
		RequestUID:  "uid-req-1",
		Phase:       e.phase,
		PollEvery:   15 * time.Second,
		WaitTimeout: 10 * time.Minute,
		Receipt:     receipt,
	}
}

func (e *delegatedApprovalExec) Inspect(_ context.Context, _ action.Plan) (action.InspectResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	detail, _ := json.Marshal(map[string]any{"phase": e.phase, "cancelled": e.cancelled})
	switch e.phase {
	case "Applied":
		applied, ready := true, true
		return action.InspectResult{Applied: &applied, Ready: &ready, ExternalPhase: "Applied", Detail: detail}, nil
	case "Rejected", "Cancelled":
		applied := false
		return action.InspectResult{Applied: &applied, ExternalPhase: e.phase, Detail: detail}, nil
	default:
		return action.InspectResult{ExternalPending: true, ExternalPhase: e.phase, Detail: detail}, nil
	}
}

func (e *delegatedApprovalExec) CancelExternal(_ context.Context, _ action.Plan, _ action.ExternalApprovalWait, _ string) (action.InspectResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.cancelCalls++
	if e.applied {
		t, r := true, true
		return action.InspectResult{Applied: &t, Ready: &r, ExternalPhase: "Applied"}, nil
	}
	e.cancelled = true
	e.phase = "Cancelled"
	f := false
	return action.InspectResult{Applied: &f, ExternalPhase: "Cancelled"}, nil
}

func newExternalWaitEnv(t *testing.T) (*cpsql.Store, *action.Runtime, *delegatedApprovalExec, *time.Time, work.Work) {
	t.Helper()
	store, err := cpsql.OpenSQLite(filepath.Join(t.TempDir(), "cp.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	now := time.Date(2026, 12, 14, 3, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	store.Clock = clock

	exec := &delegatedApprovalExec{phase: "Pending"}
	reg := action.NewRegistry()
	if err := reg.Register(exec); err != nil {
		t.Fatal(err)
	}
	rt := &action.Runtime{
		Store:    store,
		Registry: reg,
		Clock:    clock,
		Policy:   policy.Engine{Version: "v1", Environment: "staging", AllowR1WithoutApproval: true},
	}
	tpl := work.Builtin()[0]
	w, _, err := store.CreateWork(context.Background(), work.NewWork{
		TenantID:       "t1",
		Kind:           work.KindIncident,
		Title:          "prefill scale",
		Goal:           work.GoalSpec{Intent: "scale", SubjectRefs: []string{"deployment://prod/chat-prefill"}},
		Template:       tpl,
		ActorType:      "user",
		ActorID:        "alice",
		IdempotencyKey: "w-ext-1",
		Now:            now,
	})
	if err != nil {
		t.Fatal(err)
	}
	active := work.StatusActive
	w, err = store.ApplyWork(context.Background(), work.Mutation{
		TenantID: "t1", WorkID: w.ID, ExpectedVersion: w.Version, Status: &active, ActorType: "system", Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	return store, rt, exec, &now, w
}

func TestDurableExternalApprovalWaitSurvivesRestartAndAppliesWithoutDoubleDispatch(t *testing.T) {
	store, rt, exec, now, w := newExternalWaitEnv(t)
	ctx := context.Background()

	rec, err := rt.Propose(ctx, action.ProposeRequest{
		TenantID:       "t1",
		WorkID:         w.ID,
		StageID:        "mitigate",
		Generation:     w.Generation,
		Name:           "kubesentinel.deployment.scale_out",
		Target:         "deployment://prod/chat-prefill",
		Args:           json.RawMessage(`{"replicas":5}`),
		ProposedBy:     "work:" + w.ID,
		WritesMode:     work.WritesPreauthorized,
		AllowedTargets: w.Goal.SubjectRefs,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Execute releases immediately with DISPATCHED + ExternalWait, never claiming APPLIED early.
	dispatched, err := rt.Execute(ctx, "t1", rec.ID)
	if err != nil {
		t.Fatal(err)
	}
	if dispatched.State != action.StateDispatched || dispatched.DispatchClass != action.AcceptedPendingApproval ||
		dispatched.ExternalWait == nil || dispatched.ExternalWait.RequestRef != "prod/harness-req-1" {
		t.Fatalf("expected durable external approval wait state, got %+v", dispatched)
	}

	// Simulate worker restart: construct a brand-new Runtime over the same SQLite store.
	reg2 := action.NewRegistry()
	_ = reg2.Register(exec)
	rtAfterRestart := &action.Runtime{
		Store:    store,
		Registry: reg2,
		Clock:    func() time.Time { return *now },
		Policy:   rt.Policy,
	}

	// Poll #1 while still Pending: stays in DISPATCHED (neither APPLIED nor MANUAL_RECOVERY), no second Execute.
	*now = now.Add(20 * time.Second)
	polled, err := rtAfterRestart.Reconcile(ctx, "t1", rec.ID)
	if err != nil {
		t.Fatal(err)
	}
	if polled.State != action.StateDispatched || exec.execCalls != 1 {
		t.Fatalf("expected still waiting in DISPATCHED with 1 execute call, got state=%s calls=%d", polled.State, exec.execCalls)
	}

	// External operator approves and applies; next poll advances to APPLIED -> VERIFIED without re-executing.
	exec.mu.Lock()
	exec.phase = "Applied"
	exec.applied = true
	exec.mu.Unlock()

	*now = now.Add(20 * time.Second)
	applied, err := rtAfterRestart.Reconcile(ctx, "t1", rec.ID)
	if err != nil {
		t.Fatal(err)
	}
	if applied.State != action.StateApplied || applied.DispatchClass != action.ConfirmedApplied || exec.execCalls != 1 {
		t.Fatalf("expected APPLIED after external approval with 1 execute call, got %+v calls=%d", applied, exec.execCalls)
	}
}

func TestDurableExternalApprovalSupportsCancellationAndTimeoutGuard(t *testing.T) {
	t.Run("cancelled_before_external_apply", func(t *testing.T) {
		store, rt, exec, _, w := newExternalWaitEnv(t)
		ctx := context.Background()
		rec, err := rt.Propose(ctx, action.ProposeRequest{
			TenantID: "t1", WorkID: w.ID, StageID: "mitigate", Generation: w.Generation,
			Name: "kubesentinel.deployment.scale_out", Target: "deployment://prod/chat-prefill",
			Args: json.RawMessage(`{"replicas":5}`), ProposedBy: "work:" + w.ID,
			WritesMode: work.WritesPreauthorized, AllowedTargets: w.Goal.SubjectRefs,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := rt.Execute(ctx, "t1", rec.ID); err != nil {
			t.Fatal(err)
		}
		cancelled, err := rt.CancelExternal(ctx, "t1", rec.ID, "operator cancelled Work")
		if err != nil {
			t.Fatal(err)
		}
		if cancelled.State != action.StateFailed || cancelled.DispatchClass != action.DefinitelyNotSent || exec.cancelCalls != 1 {
			t.Fatalf("expected clean cancellation to FAILED, got %+v cancelCalls=%d", cancelled, exec.cancelCalls)
		}
		open, err := store.UnsettledActions(ctx, "t1", []string{"deployment://prod/chat-prefill"}, "", 10)
		if err != nil || len(open) != 0 {
			t.Fatalf("target lock/unsettled entry must be released after proven cancellation: %+v %v", open, err)
		}
	})

	t.Run("timeout_moves_to_manual_recovery_without_retry", func(t *testing.T) {
		_, rt, exec, now, w := newExternalWaitEnv(t)
		ctx := context.Background()
		rec, err := rt.Propose(ctx, action.ProposeRequest{
			TenantID: "t1", WorkID: w.ID, StageID: "mitigate", Generation: w.Generation,
			Name: "kubesentinel.deployment.scale_out", Target: "deployment://prod/chat-prefill",
			Args: json.RawMessage(`{"replicas":5}`), ProposedBy: "work:" + w.ID,
			WritesMode: work.WritesPreauthorized, AllowedTargets: w.Goal.SubjectRefs,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := rt.Execute(ctx, "t1", rec.ID); err != nil {
			t.Fatal(err)
		}
		*now = now.Add(15 * time.Minute)
		timedOut, err := rt.Reconcile(ctx, "t1", rec.ID)
		if err != nil {
			t.Fatal(err)
		}
		if timedOut.State != action.StateManualRecovery || exec.execCalls != 1 {
			t.Fatalf("expected MANUAL_RECOVERY on external approval deadline without retry, got state=%s calls=%d",
				timedOut.State, exec.execCalls)
		}
	})
}
