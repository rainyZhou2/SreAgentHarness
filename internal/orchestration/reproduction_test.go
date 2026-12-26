package orchestration

import (
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/evidence"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/work"
)

func TestInterventionRequiresVerifiedEffect(t *testing.T) {
	w := work.Work{TenantID: "t", ID: "w", Generation: 2, Status: work.StatusSucceeded}
	applied := true
	a := action.Record{Plan: action.Plan{ID: "a", TenantID: "t", WorkID: "w", Generation: 2, TargetRef: "service://ns/app"},
		UpdatedAt: time.Now(), State: action.StateVerified, Inspect: &action.InspectResult{Applied: &applied},
		Preflight: &action.PreflightResult{Allowed: true,
			Preview: &action.ChangePreview{Diffs: []action.FieldDiff{{Field: "version", Before: "v2", After: "v1"}}}}}
	if c, err := verifiedChange(w, a); err != nil || c.Before != "v2" || c.Target != a.TargetRef {
		t.Fatal(c, err)
	}
	for _, mutate := range []func(*action.Record){
		func(a *action.Record) { a.DryRun = true },
		func(a *action.Record) { a.Generation-- },
		func(a *action.Record) { a.TenantID = "other" },
		func(a *action.Record) { a.WorkID = "other" },
		func(a *action.Record) { a.Inspect = nil },
		func(a *action.Record) { a.State = action.StateRejected },
		func(a *action.Record) { a.Preflight = nil },
	} {
		bad := a
		mutate(&bad)
		if _, err := verifiedChange(w, bad); err == nil {
			t.Fatal("unverified action accepted")
		}
	}
	applied = false
	if _, err := verifiedChange(w, a); err == nil {
		t.Fatal("no effect")
	}
}

func TestReproductionMustMatchFailureObjective(t *testing.T) {
	m := &outcome.MetricExpr{Operator: outcome.OpLTE, Threshold: 0.01}
	w := work.Work{Kind: work.KindIncident, Goal: work.GoalSpec{Success: &outcome.Spec{AllOf: []outcome.Objective{{ID: "failures", Kind: outcome.KindMetric, Metric: m}}}}}
	p := evidence.Reproduction{Objective: "failures", ObservedRatio: 0.5}
	for i := range p.Trials {
		p.Trials[i].Candidate = evidence.TrialArm{Samples: 40, Failures: 20}
	}
	if !matchesFailureObjective(w, p) {
		t.Fatal("valid experiment")
	}
	p.Objective = "absent"
	if matchesFailureObjective(w, p) {
		t.Fatal("different objective")
	}
	p.Objective = "failures"
	p.ObservedRatio = 0
	if matchesFailureObjective(w, p) {
		t.Fatal("unaffected service")
	}
	p.ObservedRatio = 0.5
	m.Threshold = 0.6
	if matchesFailureObjective(w, p) {
		t.Fatal("no objective breach")
	}
}
