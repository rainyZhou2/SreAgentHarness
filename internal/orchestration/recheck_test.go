package orchestration

import (
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/work"
)

func TestCorrectionRequiresFreshExposureAfterChange(t *testing.T) {
	now := time.Now().UTC()
	ref := "service://lab/s"
	original := &outcome.Spec{StableFor: cpkit.Duration(20 * time.Second), AllOf: []outcome.Objective{{ID: "error", Kind: outcome.KindMetric, Metric: &outcome.MetricExpr{Source: "prometheus", Query: "errors", Operator: outcome.OpLTE, Threshold: .01, Aggregate: outcome.AggAll}, Window: cpkit.Duration(time.Minute)}}}
	src := work.Work{ID: "parent", TenantID: "t", Generation: 2, Goal: work.GoalSpec{SubjectRefs: []string{ref}, Success: original}}
	spec, err := buildCorrectionGoal(src, "proof1", "protect", original, false)
	if err != nil || len(spec.AllOf) != 2 || len(original.AllOf) != 1 {
		t.Fatal(spec, err)
	}
	other, err := buildCorrectionGoal(src, "proof2", "protect", original, false)
	if err != nil || other.AllOf[1].State.Predicate == spec.AllOf[1].State.Predicate {
		t.Fatal("evidence replay")
	}
	weakened := *original
	weakened.AllOf = nil
	if _, err := buildCorrectionGoal(src, "proof1", "protect", &weakened, false); err == nil {
		t.Fatal("dropped business acceptance")
	}
	w := work.Work{ID: "fix", TenantID: "t", Generation: 1, Status: work.StatusVerifying, Goal: work.GoalSpec{Labels: map[string]string{"source_work": "parent", "improvement": "true"}, Success: spec}}
	yes := true
	a := action.Record{Plan: action.Plan{ID: "act", TenantID: "t", WorkID: w.ID, Generation: 1}, State: action.StateVerified, Inspect: &action.InspectResult{Applied: &yes}, UpdatedAt: now.Add(-time.Minute)}
	obs := RecheckSample{Baseline: ProbeWindow{Start: now.Add(-40 * time.Second), End: now.Add(-30 * time.Second), Requests: 35}, Replay: ProbeWindow{Start: now.Add(-9 * time.Second), End: now, Requests: 31, Exposures: 15}}
	fact, err := RecheckFact(w, a, obs, now)
	if err != nil || fact.Value != "passed" || fact.SubjectRef != ref || fact.Predicate != spec.AllOf[1].State.Predicate {
		t.Fatal(fact, err)
	}
	for i := range 8 {
		b, m := a, obs
		switch i {
		case 0:
			b.Generation++
		case 1:
			b.DryRun = true
		case 2:
			m.Replay.Exposures = 0
		case 3:
			m.Replay.Failures = 1
		case 4:
			m.Baseline.End = m.Replay.End
		case 5:
			b.UpdatedAt = m.Replay.Start
		case 6:
			m.Replay.End = now.Add(time.Second)
		case 7:
			m.Baseline.Requests = 0
		}
		if f, e := RecheckFact(w, b, m, now); e == nil && f.Value == "passed" {
			t.Fatal("unsafe recurrence check", i)
		}
	}
}

func TestBoundCorrection(t *testing.T) {
	g := &outcome.Spec{StableFor: cpkit.Duration(60 * time.Second), AllOf: []outcome.Objective{{ID: "healthy", Kind: outcome.KindState, State: &outcome.StateExpr{Predicate: "ready", Equals: "true"}}}}
	parent := work.Work{ID: "incident", TenantID: "t", Generation: 1, Status: work.StatusSucceeded, Kind: work.KindIncident, Goal: work.GoalSpec{Success: g, SubjectRefs: []string{"service://lab/checkout"}}}
	goal, err := buildCorrectionGoal(parent, "proof", "title", g, false)
	if err != nil {
		t.Fatal(err)
	}
	child := work.Work{TenantID: "t", Title: "title", Kind: work.KindRequest, Goal: work.GoalSpec{Success: goal, Labels: map[string]string{"source_work": "incident", "improvement": "true"}}}
	if !boundCorrection(parent, child, "proof") || boundCorrection(parent, child, "other") {
		t.Fatal("proof identity")
	}
	child.Goal.Success.AllOf[0].State.Equals = "false"
	if boundCorrection(parent, child, "proof") {
		t.Fatal("weakened acceptance")
	}
}
