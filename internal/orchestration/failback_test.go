package orchestration

import (
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/evidence"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/work"
)

func TestFailbackRequiresBoundSuccessfulRouteCycle(t *testing.T) {
	now := time.Now().UTC()
	subject := "service://ns/cart"
	src := work.Work{TenantID: "t", ID: "origin", Generation: 1, Goal: work.GoalSpec{SubjectRefs: []string{subject}, Success: &outcome.Spec{StableFor: cpkit.Duration(20 * time.Second), AllOf: []outcome.Objective{{ID: "slo", Kind: outcome.KindState, State: &outcome.StateExpr{Predicate: "ready", Equals: "true"}}}}}}
	spec, err := buildCorrectionGoal(src, "finding", "fix", src.Goal.Success, true)
	if err != nil {
		t.Fatal(err)
	}
	w := work.Work{ID: "fix", Generation: 1, TenantID: "t", Status: work.StatusVerifying, Template: work.Template{RequireFailback: true}, Goal: work.GoalSpec{Success: spec, SubjectRefs: []string{subject, "cfg://x"}, Labels: map[string]string{"source_work": "origin", "improvement": "true"}}}
	yes := true
	diff := action.FieldDiff{Field: "route", Before: "standby", After: "policy"}
	a := action.Record{Plan: action.Plan{ID: "a", TenantID: "t", WorkID: w.ID, Generation: 1, TargetUID: "uid", TargetRef: "cfg://x", TargetVersion: "1", IntentHash: "bound"}, State: action.StateVerified, Preflight: &action.PreflightResult{Allowed: true, Preview: &action.ChangePreview{Diffs: []action.FieldDiff{diff}}}, Inspect: &action.InspectResult{Applied: &yes, Ready: &yes, ObservedVersion: "2"}, UpdatedAt: now.Add(-time.Minute)}
	window := func(end time.Time) evidence.RouteWindow {
		return evidence.RouteWindow{Start: end.Add(-8 * time.Second), End: end, Requests: 30, PrimaryOK: 30}
	}
	v := FailbackSample{ActionID: a.ID, IntentHash: a.IntentHash, Subject: subject, Target: a.TargetRef, TargetUID: a.TargetUID, Version: "2", Diff: diff, Baseline: window(now.Add(-40 * time.Second)), Replay: window(now.Add(-23 * time.Second)), Return: window(now)}
	v.Replay.PrimaryOK = 0
	v.Replay.Exposures = 30
	v.Replay.FallbackOK = 30
	f, err := FailbackFact(w, a, v, now)
	if err != nil || f.Value != "passed" || f.ObservedAt != now {
		t.Fatal(f, err)
	}
	retry := w
	retry.Template.Stages = []work.Stage{{ID: "accept", Type: work.StageVerify}}
	retry.StageState = mustJSON(stageState{StageID: "accept", Generation: w.Generation, StartedAt: v.Baseline.Start.Add(time.Second), VerificationID: "new"})
	if _, err := FailbackFact(retry, a, v, now); err == nil {
		t.Fatal("accepted a baseline from before the verification retry")
	}
	retry.StageState = mustJSON(stageState{StageID: "accept", Generation: w.Generation, StartedAt: v.Baseline.Start.Add(-time.Second), VerificationID: "new"})
	fresh, err := FailbackFact(retry, a, v, now)
	if err != nil || fresh.Predicate == f.Predicate || fresh.Value != "passed" {
		t.Fatalf("retry is not isolated: %+v %v", fresh, err)
	}
	if _, err := RecheckFact(w, a, RecheckSample{}, now); err == nil {
		t.Fatal("accepted a legacy check")
	}
	for name, change := range map[string]func(*FailbackSample){
		"different intent":          func(p *FailbackSample) { p.IntentHash = "other" },
		"different action":          func(p *FailbackSample) { p.ActionID = "b" },
		"wrong UID":                 func(p *FailbackSample) { p.TargetUID = "recreated" },
		"wrong target":              func(p *FailbackSample) { p.Target = "cfg://y" },
		"wrong service":             func(p *FailbackSample) { p.Subject = "service://ns/pay" },
		"stale version":             func(p *FailbackSample) { p.Version = "1" },
		"unrelated route":           func(p *FailbackSample) { p.Diff.Field = "other" },
		"healthy standby":           func(p *FailbackSample) { p.Return.PrimaryOK = 0; p.Return.FallbackOK = 30 },
		"exposure without fallback": func(p *FailbackSample) { p.Replay.FallbackOK = 0; p.Replay.PrimaryOK = 30 },
		"under sampled":             func(p *FailbackSample) { p.Replay.FallbackOK = 1; p.Replay.PrimaryOK = 29; p.Replay.Exposures = 1 },
		"overlap":                   func(p *FailbackSample) { p.Replay.Start = p.Baseline.Start },
		"predates action":           func(p *FailbackSample) { p.Baseline.Start = a.UpdatedAt.Add(-time.Second) },
		"missing observations":      func(p *FailbackSample) { p.Return.PrimaryOK-- },
		"future":                    func(p *FailbackSample) { p.Return.End = now.Add(time.Second) },
		"stale":                     func(p *FailbackSample) { p.Return = window(now.Add(-11 * time.Second)) },
	} {
		t.Run(name, func(t *testing.T) {
			bad := v
			change(&bad)
			if f, e := FailbackFact(w, a, bad, now); e == nil && f.Value == "passed" {
				t.Fatal("unsafe acceptance")
			}
		})
	}
	v.Return.PrimaryOK--
	v.Return.Failures++
	if f, e := FailbackFact(w, a, v, now); e != nil || f.Value != "failed" {
		t.Fatal("regression did not supersede earlier success", f, e)
	}
}

func TestFailbackSubjectComesFromBusinessMetrics(t *testing.T) {
	svc := "service://production/read"
	src := work.Work{ID: "source", TenantID: "t", Goal: work.GoalSpec{SubjectRefs: []string{"configmap://ns/path", svc}}}
	src.Goal.Success = &outcome.Spec{StableFor: cpkit.Duration(20 * time.Second), AllOf: []outcome.Objective{{ID: "rate", TargetRef: svc, Kind: outcome.KindMetric, Window: cpkit.Duration(15 * time.Second), Metric: &outcome.MetricExpr{Query: "error", Source: "prometheus", Operator: outcome.OpLTE, Threshold: 0.01, Aggregate: outcome.AggAll}}}}
	spec, err := buildCorrectionGoal(src, "proof", "recover", src.Goal.Success, true)
	if err != nil || spec.AllOf[1].TargetRef != svc {
		t.Fatalf("bound to wrong subject %v %v", spec, err)
	}
}

func TestFailbackReceiptCannotBeReusedByAnotherAction(t *testing.T) {
	a := action.Record{Plan: action.Plan{TenantID: "t", WorkID: "w", Generation: 1, ID: "a", IntentHash: "hash"}, State: action.StateVerified}
	const predicate = "failback_test"
	want := receiptPredicate(predicate, a)
	for _, change := range []func(*action.Record){
		func(b *action.Record) { b.TenantID = "other" },
		func(b *action.Record) { b.WorkID = "other" },
		func(b *action.Record) { b.Generation++ },
		func(b *action.Record) { b.ID = "other" },
		func(b *action.Record) { b.IntentHash = "other" },
	} {
		b := a
		change(&b)
		if receiptPredicate(predicate, b) == want {
			t.Fatal("cross-action replay")
		}
	}
}
