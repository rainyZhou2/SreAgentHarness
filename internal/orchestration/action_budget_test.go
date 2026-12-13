package orchestration

import (
	"context"
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/quota"
	"go-sre-harness/internal/work"
)

type meteredRollback struct {
	*rollback
	free int64
}

func (r *meteredRollback) Preflight(context.Context, action.Plan) (action.PreflightResult, error) {
	return action.PreflightResult{Allowed: true, Resources: []quota.Quote{{Demand: quota.Demand{Resource: quota.ResourceGPU, Scope: "*", Units: 1}, Available: r.free, ObservedAt: r.world.Clock.Now()}}}, nil
}

func TestBudgetWaitReusesApprovedAction(t *testing.T) {
	h := newHarness(t, domain.RiskR2)
	worker := &meteredRollback{rollback: h.exec, free: 1}
	h.acts.Registry = action.NewRegistry()
	if err := h.acts.Registry.Register(worker); err != nil {
		t.Fatal(err)
	}
	w := h.create("mitigate", &outcome.Spec{AllOf: []outcome.Objective{{ID: "image", Kind: outcome.KindState, State: &outcome.StateExpr{Predicate: "image", Equals: "v1"}, Freshness: cpkit.Duration(time.Hour)}}})
	h.settle(w.ID, work.StatusActive)
	h.runs.finishAll(rcaResult, true)
	h.settle(w.ID, work.StatusWaiting)
	acts, err := h.store.ListActions(h.ctx, "t1", w.ID)
	if err != nil || len(acts) != 1 {
		t.Fatalf("actions %v %v", acts, err)
	}
	a := acts[0]
	if _, err := h.acts.Decide(h.ctx, "t1", a.ID, "carol", "approve", a.IntentHash, "", "alice"); err != nil {
		t.Fatal(err)
	}
	worker.free = 0
	if err := h.store.WakeWork(h.ctx, "t1", w.ID, "approval", "user", "carol", nil); err != nil {
		t.Fatal(err)
	}
	w = h.settle(w.ID, work.StatusWaiting)
	if !strings.Contains(w.Reason, quota.ErrExhausted.Error()) || worker.calls != 0 {
		t.Fatalf("reason=%s calls=%d", w.Reason, worker.calls)
	}
	worker.free = 1
	h.clock.Add(time.Minute)
	w = h.settle(w.ID, work.StatusSucceeded)
	acts, err = h.store.ListActions(h.ctx, "t1", w.ID)
	if err != nil || len(acts) != 1 || acts[0].IntentHash != a.IntentHash || w.Status != work.StatusSucceeded || h.runs.started() != 1 || worker.calls != 1 {
		t.Fatalf("status=%s actions=%v runs=%d calls=%d err=%v", w.Status, acts, h.runs.started(), worker.calls, err)
	}
}
