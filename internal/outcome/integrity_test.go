package outcome

import (
	"context"
	"errors"
	"testing"
	"time"

	"go-sre-harness/internal/cpkit"
)

func TestOptionalOnlyOutcomeCannotSucceed(t *testing.T) {
	spec := Spec{AnyOf: []Objective{{ID: "advisory", Kind: KindHuman, Optional: true}}}
	if err := spec.Normalize(); !errors.Is(err, ErrInvalidSpec) {
		t.Errorf("optional-only spec: %v", err)
	}
	got := (&Evaluator{}).Evaluate(context.Background(), spec, Input{Now: t0, Human: map[string]bool{"advisory": true}})
	if got.RawVerdict != Inconclusive || got.Verdict != Inconclusive || got.SatisfiedSince != nil {
		t.Fatalf("stored optional-only spec verified: %+v", got)
	}
	got.RawVerdict, got.Verdict = Satisfied, Satisfied
	if got.ValidateSpec(spec) == nil {
		t.Fatal("optional-only success passed validation")
	}
}

func TestMetricRequiresDistinctSampleTimestamps(t *testing.T) {
	spec := latencySpec(0)
	e := Evaluator{Metrics: MetricSourceMap{"prom": fakeMetric{fn: func(MetricQuery) (MetricResult, error) {
		return MetricResult{Samples: series(t0, 5, 0, func(int) float64 { return 100 })}, nil
	}}}}
	got := e.Evaluate(context.Background(), spec, Input{Now: t0})
	if got.Verdict != Inconclusive || got.Objectives[0].Samples != 1 {
		t.Fatalf("repeated timestamps counted as separate evidence: %+v", got)
	}
}

func TestMetricRejectsConflictingValuesAtSameTimestamp(t *testing.T) {
	spec := latencySpec(0)
	spec.AllOf[0].Metric.Aggregate = AggLast
	e := Evaluator{Metrics: MetricSourceMap{"prom": fakeMetric{fn: func(MetricQuery) (MetricResult, error) {
		samples := series(t0, 5, time.Second, func(int) float64 { return 100 })
		return MetricResult{Samples: append(samples, Sample{T: t0, V: 800})}, nil
	}}}}
	got := e.Evaluate(context.Background(), spec, Input{Now: t0})
	if got.Verdict != Inconclusive {
		t.Fatalf("conflicting values produced a definite result: %+v", got)
	}
}

func TestStabilityUsesObservationTime(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{KindMetric, KindState} {
		t.Run(kind, func(t *testing.T) {
			observed := t0
			spec := latencySpec(30 * time.Second)
			state := fakeState{}
			e := Evaluator{States: state, Metrics: MetricSourceMap{"prom": fakeMetric{fn: func(MetricQuery) (MetricResult, error) {
				return MetricResult{Samples: series(observed, 5, time.Second, func(int) float64 { return 100 })}, nil
			}}}}
			if kind == KindState {
				spec.AllOf[0] = Objective{ID: "ready", Kind: KindState, TargetRef: "service://prod/api", State: &StateExpr{Predicate: "ready", Equals: "yes"}}
			}
			state["service://prod/api|ready"] = FactValue{Value: "yes", ObservedAt: observed}
			first := e.Evaluate(ctx, spec, Input{Now: t0})
			now := t0.Add(30 * time.Second)
			repeated := e.Evaluate(ctx, spec, Input{Now: now, Previous: &first})
			if repeated.Verdict != Inconclusive {
				t.Errorf("repeated observation advanced stability: %+v", repeated)
			}
			observed = now
			state["service://prod/api|ready"] = FactValue{Value: "yes", ObservedAt: observed}
			fresh := e.Evaluate(ctx, spec, Input{Now: now, Previous: &repeated})
			if kind == KindMetric {
				// The fresh samples begin after the original observations.
				if fresh.Verdict != Inconclusive {
					t.Errorf("unobserved sample interval advanced stability: %+v", fresh)
				}
			} else if fresh.Verdict != Satisfied {
				t.Errorf("a fresh, timely state observation failed to advance stability: %+v", fresh)
			}
		})
	}
}

func TestStabilityDoesNotCarryAcrossDisjointAnyOfEvidence(t *testing.T) {
	spec := latencySpec(30 * time.Second)
	spec.AnyOf, spec.AllOf = spec.AllOf, nil
	alternative := spec.AnyOf[0]
	metric := *alternative.Metric
	metric.Query = "alternative"
	alternative.ID, alternative.Metric = "alternative", &metric
	spec.AnyOf = append(spec.AnyOf, alternative)
	e := Evaluator{Metrics: MetricSourceMap{"prom": fakeMetric{fn: func(q MetricQuery) (MetricResult, error) {
		switch {
		case q.Query == "p99" && q.End.Before(t0.Add(30*time.Second)):
			return MetricResult{Samples: series(t0, 5, time.Second, func(int) float64 { return 100 })}, nil
		case q.Query == "alternative" && q.End.After(t0):
			step := (q.End.Sub(t0) - 10*time.Second) / 4
			return MetricResult{Samples: series(q.End, 5, step, func(int) float64 { return 100 })}, nil
		default:
			return MetricResult{}, nil
		}
	}}}}
	first := e.Evaluate(context.Background(), spec, Input{Now: t0})
	middle := e.Evaluate(context.Background(), spec, Input{Now: t0.Add(20 * time.Second), Previous: &first})
	got := e.Evaluate(context.Background(), spec, Input{Now: t0.Add(35 * time.Second), Previous: &middle})
	if got.Verdict != Inconclusive {
		t.Fatalf("switched alternatives across an observation gap: %+v", got)
	}
}

func TestDefaultFreshnessRejectsStaleEvidence(t *testing.T) {
	spec := latencySpec(0)
	spec.AllOf[0].Freshness = 0
	spec.AllOf = append(spec.AllOf, Objective{ID: "ready", Kind: KindState, TargetRef: "service://prod/api", State: &StateExpr{Predicate: "ready", Equals: "yes"}})
	observed := t0.Add(-2 * time.Minute)
	e := Evaluator{
		States: fakeState{"service://prod/api|ready": {Value: "yes", ObservedAt: observed}},
		Metrics: MetricSourceMap{"prom": fakeMetric{fn: func(MetricQuery) (MetricResult, error) {
			return MetricResult{Samples: series(observed, 5, time.Second, func(int) float64 { return 100 })}, nil
		}}},
	}
	got := e.Evaluate(context.Background(), spec, Input{Now: t0})
	for _, objective := range got.Objectives {
		if objective.Verdict != Inconclusive {
			t.Errorf("%s accepted stale evidence: %+v", objective.ID, objective)
		}
	}
}

func TestStableOutcomeValidationRequiresObservationExtent(t *testing.T) {
	spec := latencySpec(time.Minute)
	e := Evaluator{Metrics: MetricSourceMap{"prom": fakeMetric{fn: func(q MetricQuery) (MetricResult, error) {
		return MetricResult{Samples: series(q.End, 10, time.Second, func(int) float64 { return 100 })}, nil
	}}}}
	got := e.Evaluate(context.Background(), spec, Input{Now: t0})
	got.SatisfiedSince, got.Verdict = &t0, Satisfied
	got.EvaluatedAt = t0.Add(time.Minute)
	if got.ValidateSpec(spec) == nil {
		t.Fatal("validation accepted a clock ahead of the observations")
	}
}

type coveredEvents struct{ fakeEvents }

func (f coveredEvents) CountEventsWithCoverage(context.Context, string, string, string, time.Time, time.Time) (int, bool, error) {
	return int(f.fakeEvents), true, nil
}

func TestZeroEventsRequiresWindowCoverage(t *testing.T) {
	for _, tc := range []struct {
		name   string
		events EventSource
		absent bool
		want   Verdict
	}{
		{"uncovered absence", fakeEvents(0), true, Inconclusive},
		{"uncovered presence", fakeEvents(0), false, Inconclusive},
		{"known absence", coveredEvents{}, true, Satisfied},
		{"known lack of presence", coveredEvents{}, false, NotSatisfied},
		{"observed presence", fakeEvents(1), false, Satisfied},
		{"observed counterexample", fakeEvents(1), true, NotSatisfied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := Spec{AllOf: []Objective{{ID: "quiet", Kind: KindEvent, Event: &EventExpr{Type: "alert.firing", Absent: tc.absent}, Window: cpkit.Duration(time.Minute)}}}
			got := (&Evaluator{Events: tc.events}).Evaluate(context.Background(), spec, Input{Now: t0})
			if got.Verdict != tc.want {
				t.Fatalf("got %v, want %s", got, tc.want)
			}
		})
	}
}

func TestStabilizationRejectsUnrelatedOrUncoveredPrevious(t *testing.T) {
	spec := latencySpec(5 * time.Minute)
	e := &Evaluator{Metrics: MetricSourceMap{"prom": fakeMetric{fn: func(q MetricQuery) (MetricResult, error) {
		return MetricResult{Samples: series(q.End, 10, time.Minute, func(int) float64 { return 100 })}, nil
	}}}}
	first := e.Evaluate(context.Background(), spec, Input{TenantID: "t", WorkID: "w", Now: t0})
	for _, tc := range []struct {
		name   string
		delta  time.Duration
		change func(*Evaluation)
	}{
		{"foreign tenant", 5 * time.Minute, func(p *Evaluation) { p.TenantID = "other" }},
		{"foreign work", 5 * time.Minute, func(p *Evaluation) { p.WorkID = "other" }},
		{"unobserved gap", time.Hour, func(*Evaluation) {}},
		{"future evaluation", 5 * time.Minute, func(p *Evaluation) { p.EvaluatedAt = t0.Add(time.Hour) }},
		{"missing stabilization time", 5 * time.Minute, func(p *Evaluation) { zero := time.Time{}; p.SatisfiedSince = &zero }},
		{"invalid chronology", 5 * time.Minute, func(p *Evaluation) { s := t0.Add(time.Minute); p.SatisfiedSince = &s }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prev := first
			tc.change(&prev)
			now := t0.Add(tc.delta)
			got := e.Evaluate(context.Background(), spec, Input{TenantID: "t", WorkID: "w", Now: now, Previous: &prev})
			if got.Verdict != Inconclusive || got.SatisfiedSince == nil || !got.SatisfiedSince.Equal(now) {
				t.Fatalf("inherited invalid clock: %+v", got)
			}
		})
	}
}

func TestStateRejectsFutureAndMissingObservationTime(t *testing.T) {
	spec := Spec{AllOf: []Objective{{ID: "ready", Kind: KindState, TargetRef: "service://prod/api", State: &StateExpr{Predicate: "ready", Equals: "yes"}}}}
	if err := spec.Normalize(); err != nil {
		t.Fatal(err)
	}
	for _, at := range []time.Time{{}, t0.Add(time.Second)} {
		e := Evaluator{States: fakeState{"service://prod/api|ready": {Value: "yes", ObservedAt: at}}}
		got := e.Evaluate(context.Background(), spec, Input{Now: t0})
		if got.Verdict != Inconclusive {
			t.Fatalf("invalid observed_at %s accepted: %+v", at, got)
		}
	}
}

func TestStabilizationCannotBridgeMetricSampleGap(t *testing.T) {
	spec := latencySpec(5 * time.Minute)
	now := t0.Add(5 * time.Minute)
	e := Evaluator{Metrics: MetricSourceMap{"prom": fakeMetric{fn: func(q MetricQuery) (MetricResult, error) {
		samples := series(q.End, 4, time.Second, func(int) float64 { return 100 })
		samples = append(samples, Sample{T: t0.Add(-time.Second), V: 100})
		return MetricResult{Samples: samples}, nil
	}}}}
	prev := Evaluation{TenantID: "t", WorkID: "w", SpecHash: spec.Hash(), RawVerdict: Satisfied, Verdict: Inconclusive, EvaluatedAt: t0, SatisfiedSince: &t0}
	got := e.Evaluate(context.Background(), spec, Input{TenantID: "t", WorkID: "w", Now: now, Previous: &prev})
	if got.Verdict != Inconclusive || !got.SatisfiedSince.Equal(now) {
		t.Fatalf("sample gap bridged: %+v", got)
	}
}
