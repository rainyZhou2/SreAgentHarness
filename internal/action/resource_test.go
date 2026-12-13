package action_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/quota"
)

type meteredDeploy struct {
	*fakeDeploy
	quote quota.Quote
}

func (d *meteredDeploy) Preflight(context.Context, action.Plan) (action.PreflightResult, error) {
	return action.PreflightResult{Allowed: true, Resources: []quota.Quote{d.quote}}, nil
}

func TestResourceApprovalAndRecovery(t *testing.T) {
	forEachStore(t, func(t *testing.T, e *env) {
		e.observe("v1", 1, t0)
		d := &meteredDeploy{fakeDeploy: e.deploy("pool.scale", domain.RiskR1), quote: quota.Quote{Demand: quota.Demand{Resource: quota.ResourceGPU, Scope: "*", Units: 2}, Available: 4, ObservedAt: t0}}
		rt := e.runtime(d)
		r := e.propose(rt, e.work(), d.name, "v2")
		if len(r.Resources) != 1 || r.Resources[0] != d.quote.Demand {
			t.Fatalf("unbound demand: %+v", r.Resources)
		}
		modified := r.Plan
		modified.Resources = []quota.Demand{{Resource: quota.ResourceGPU, Scope: "*", Units: 1}}
		modified.Seal()
		if modified.IntentHash == r.IntentHash {
			t.Fatal("demand not covered by intent")
		}
		d.quote.Units = 1
		if _, err := rt.Execute(e.ctx, e.tn, r.ID); !errors.Is(err, action.ErrPrecondition) || d.callCount() != 0 {
			t.Fatalf("changed demand dispatched: %v", err)
		}
		d.quote.Units = 2
		r = e.propose(rt, e.work(), d.name, "v2")
		d.quote.Available = 1
		if _, err := rt.Execute(e.ctx, e.tn, r.ID); !errors.Is(err, quota.ErrExhausted) || d.callCount() != 0 {
			t.Fatalf("no capacity: %v", err)
		}
		d.quote.Available = 4
		d.noInspect = true
		rt.RequireEffectVerification = true
		applied, err := rt.Execute(e.ctx, e.tn, r.ID)
		if err != nil || applied.State != action.StateApplied || d.callCount() != 1 {
			t.Fatalf("retry %s %v", applied.State, err)
		}
		out, err := rt.VerifyEffect(e.ctx, e.tn, r.ID, t0.Add(-time.Second))
		if err != nil || out.State != action.StateManualRecovery {
			t.Fatalf("unverified action %s %v", out.State, err)
		}
		holds, err := e.store.ActiveReservations(e.ctx, e.tn, 10)
		if err != nil || len(holds) != 1 {
			t.Fatalf("lost hold: %v %v", holds, err)
		}
		if _, err := rt.Resolve(e.ctx, e.tn, r.ID, "operator", false, "confirmed rollback"); err != nil {
			t.Fatal(err)
		}
		holds, err = e.store.ActiveReservations(e.ctx, e.tn, 10)
		if err != nil || len(holds) != 0 {
			t.Fatalf("leaked hold: %v %v", holds, err)
		}
	})
}

func TestBudgetRequiresProviderConvergenceWithCustomEffect(t *testing.T) {
	forEachStore(t, func(t *testing.T, e *env) {
		e.observe("v1", 1, t0)
		d := &meteredDeploy{fakeDeploy: e.deploy("pool.scale", domain.RiskR1), quote: quota.Quote{Demand: quota.Demand{Resource: quota.ResourceGPU, Scope: "*", Units: 2}, Available: 4, ObservedAt: t0}}
		rt := e.runtime(d)
		rt.RequireEffectVerification = true
		r, err := rt.Propose(e.ctx, action.ProposeRequest{TenantID: e.tn, WorkID: e.work(), Generation: 1, Name: d.name, Target: target,
			Args: json.RawMessage(`{"to_image":"v2"}`), ProposedBy: "work-owner",
			Effect: &outcome.Spec{AllOf: []outcome.Objective{{ID: "health", Kind: outcome.KindState, State: &outcome.StateExpr{Predicate: "health", Equals: "ok"}}}}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := rt.Execute(e.ctx, e.tn, r.ID); err != nil {
			t.Fatal(err)
		}
		e.clock.add(time.Second)
		rt.Outcomes.States = healthObservation{e.clock.now()}
		d.noInspect = true
		deadline := t0.Add(time.Minute)
		if out, err := rt.VerifyEffect(e.ctx, e.tn, r.ID, deadline); err != nil || out.State != action.StateVerifying {
			t.Fatalf("health alone freed the budget: %s %v", out.State, err)
		}
		d.noInspect = false
		if out, err := rt.VerifyEffect(e.ctx, e.tn, r.ID, deadline); err != nil || out.State != action.StateVerified {
			t.Fatalf("provider verification: %s %v", out.State, err)
		}
	})
}

type reversibleBudget struct{ plannedCompensation }

func (d reversibleBudget) Preflight(_ context.Context, p action.Plan) (action.PreflightResult, error) {
	pf := action.PreflightResult{Allowed: true}
	if p.CompensatesID == "" {
		pf.Resources = []quota.Quote{{Demand: quota.Demand{Resource: quota.ResourceGPU, Scope: "test", Units: 2}, Available: 2, ObservedAt: t0}}
	}
	return pf, nil
}
func (d reversibleBudget) Inspect(context.Context, action.Plan) (action.InspectResult, error) {
	yes := true
	return action.InspectResult{Applied: &yes, Ready: &yes}, nil
}
func (d reversibleBudget) AssessChange(context.Context, action.Record, time.Time) (outcome.Verdict, string) {
	return outcome.NotSatisfied, "latency regression"
}

func TestVerifiedResourceRegressionRequiresNewApproval(t *testing.T) {
	forEachStore(t, func(t *testing.T, e *env) {
		ex := reversibleBudget{plannedCompensation{compensationWithoutReceipt{e.deploy("pool.scale", domain.RiskR1)}}}
		rt := e.runtime(ex)
		e.observe("checkout:v2", 1, t0)
		rec := e.propose(rt, e.work(), ex.name, "checkout:v1")
		if _, err := rt.Execute(e.ctx, e.tn, rec.ID); err != nil {
			t.Fatal(err)
		}
		e.clock.add(time.Second)
		r, err := rt.VerifyEffect(e.ctx, e.tn, rec.ID, t0.Add(time.Minute))
		if err != nil || r.State != action.StateDegraded || !r.RecommendCompensation {
			t.Fatalf("%s %v", r.State, err)
		}
		holds, err := e.store.ActiveReservations(e.ctx, e.tn, 10)
		if err != nil || len(holds) != 0 {
			t.Fatal(holds, err)
		}
		e.observe("checkout:v1", 2, e.clock.now())
		_, comp, err := rt.ProposeCompensation(e.ctx, e.tn, r.ID, "automation", "preauthorized")
		if err != nil || comp.State != action.StateWaitingApproval || comp.RestoreEffectKey != r.EffectKey {
			t.Fatalf("approval: %s %v", comp.State, err)
		}
	})
}
