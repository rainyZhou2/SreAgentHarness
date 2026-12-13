package experience

import (
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/evidence"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/work"
)

func TestActionContributionSeparatesFourQuestions(t *testing.T) {
	t0 := time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)
	dispatched := t0.Add(2 * time.Minute)
	recoveredAt := t0.Add(5 * time.Minute) // user latency recovered at +5m
	lateReady := t0.Add(8 * time.Minute)   // new replica became ready/serving 3m AFTER user latency recovered (§6.4)
	earlyReady := t0.Add(3 * time.Minute)  // replica became ready before recovery

	m := func(startMin, endMin int, val float64) Measurement {
		from, through := t0.Add(time.Duration(startMin)*time.Minute), t0.Add(time.Duration(endMin)*time.Minute)
		return Measurement{WorkID: "w1", ID: "ttft", At: through, From: &from, Through: &through, Value: val}
	}

	secs := 600.0
	root := work.Work{ID: "w1", Status: work.StatusSucceeded, Generation: 1, CreatedAt: t0}

	// Case 1 (§6.4 critical counterexample): scale-out applied and user recovered,
	// root cause inconclusive, but replica ReadySince is 3m after user recovery -> NO_CLEAR_BENEFIT.
	d := Detail{
		Sample: Sample{
			WorkID:          "w1",
			Status:          work.StatusSucceeded,
			Generation:      1,
			RecoverySeconds: &secs,
			Actions: []Change{{
				ID: "act-1", WorkID: "w1", Name: "serving.scale_prefill", Target: "deployment://prod/prefill",
				State: action.StateVerified, Applied: true, Dispatched: &dispatched,
			}},
			Measurements: []Measurement{m(0, 1, 1.2), m(3, 5, 0.3)},
		},
	}
	d.Effects = d.Sample.effects()
	attr := d.buildAttribution(root, attributionMeta{
		readySince:     map[string]time.Time{"act-1": lateReady},
		dispatchClass:  map[string]string{"act-1": action.ConfirmedApplied},
		rawSatisfiedAt: &recoveredAt,
		objectiveOps:   map[string]string{"ttft": outcome.OpLT},
	})
	if attr.ChangeEffect != EffectApplied || attr.UserRecovery != RecoveryRecovered || attr.RootCause != RootCauseInconclusive {
		t.Fatalf("unexpected 4-question separation: %+v", attr)
	}
	if len(attr.Actions) != 1 || attr.Actions[0].Contribution != ContributionNoClearBenefit {
		t.Fatalf("late replica readiness must not claim benefit: %+v", attr.Actions)
	}

	// Case 2: replica became ready BEFORE recovery, pre/post disjoint measurements improved,
	// while root cause is contested -> BENEFICIAL action, CONTESTED root cause.
	d.Hypotheses = []Hypothesis{{WorkID: "w1", Key: "h1", Verdict: evidence.DecisionContested}}
	attr = d.buildAttribution(root, attributionMeta{
		readySince:     map[string]time.Time{"act-1": earlyReady},
		dispatchClass:  map[string]string{"act-1": action.ConfirmedApplied},
		rawSatisfiedAt: &recoveredAt,
		objectiveOps:   map[string]string{"ttft": outcome.OpLT},
	})
	if attr.Actions[0].Contribution != ContributionBeneficial || attr.RootCause != RootCauseContested {
		t.Fatalf("expected BENEFICIAL action with CONTESTED root cause: %+v", attr)
	}

	// Case 3: unknown dispatch receipt -> UNKNOWN change effect, UNIDENTIFIABLE contribution.
	dUnknown := Detail{
		Sample: Sample{
			WorkID:     "w1",
			Status:     work.StatusBlocked,
			Unresolved: true,
			Actions: []Change{{
				ID: "act-u", WorkID: "w1", Name: "serving.scale_prefill", Target: "deployment://prod/prefill",
				State: action.StateManualRecovery, Applied: false, Dispatched: &dispatched,
			}},
		},
	}
	attrUnknown := dUnknown.buildAttribution(work.Work{ID: "w1", Status: work.StatusBlocked}, attributionMeta{
		dispatchClass: map[string]string{"act-u": action.PossiblyDispatched},
	})
	if attrUnknown.ChangeEffect != EffectUnknown || attrUnknown.UserRecovery != RecoveryInsufficient ||
		attrUnknown.Actions[0].Contribution != ContributionUnidentifiable {
		t.Fatalf("unknown dispatch attribution: %+v", attrUnknown)
	}

	// Case 4: degraded / unsafe action -> HARMFUL.
	dHarmful := d
	dHarmful.Actions = []Change{{
		ID: "act-bad", WorkID: "w1", Name: "traffic.shift", Target: "virtualservice://prod/chat",
		State: action.StateDegraded, Applied: true, Dispatched: &dispatched,
	}}
	attrHarmful := dHarmful.buildAttribution(root, attributionMeta{
		dispatchClass: map[string]string{"act-bad": action.ConfirmedApplied},
	})
	if attrHarmful.Actions[0].Contribution != ContributionHarmful {
		t.Fatalf("degraded action must be HARMFUL: %+v", attrHarmful.Actions)
	}
}
