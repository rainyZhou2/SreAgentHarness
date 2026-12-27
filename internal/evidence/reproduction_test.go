package evidence

import (
	"testing"
	"time"

	"go-sre-harness/internal/cpkit"
)

func TestControlledReproduction(t *testing.T) {
	at := time.Now().UTC()
	change := Intervention{Scope: DecisionScope{"tenant", "work", 2}, ActionID: "action", Target: "service://ns/cart", Field: "release", Before: "b", After: "a", VerifiedAt: at.Add(-time.Minute)}
	arm := func(unit, version string, n int) TrialArm {
		return TrialArm{Unit: unit, Value: version, Digest: cpkit.MustHash(version), Input: cpkit.MustHash("corpus"), Samples: 40, Failures: n}
	}
	proof := Reproduction{Objective: "errors", ObservedRatio: 0.5, Context: cpkit.MustHash("environment"), Trials: [2]MatchedTrial{
		{Start: at.Add(-4 * time.Second), End: at.Add(-3 * time.Second), Candidate: arm("1", "b", 12), Control: arm("2", "a", 0)},
		{Start: at.Add(-2 * time.Second), End: at.Add(-time.Second), Candidate: arm("3", "b", 12), Control: arm("4", "a", 0), ControlFirst: true},
	}}
	rec, err := proof.Evidence(change, at)
	if err != nil {
		t.Fatal(err)
	}
	if rec.Summary != "Historical incident reproduction on release. Original setting b failed 12/40 and 12/40 requests. Mitigation a failed 0/40 in each control." {
		t.Fatalf("ambiguous trial populations: %s", rec.Summary)
	}
	for _, tc := range []struct {
		statement string
		gen       int
		want      string
	}{{rec.Claims[0], 2, DecisionConfirmed}, {"database failed", 2, DecisionInconclusive}, {rec.Claims[0], 3, DecisionInconclusive}} {
		scope := change.Scope
		scope.Generation = tc.gen
		env := ResultEnvelope{RunID: rec.ID, Status: "COMPLETED", Hypotheses: []ResultHypothesis{{Statement: tc.statement, Supports: []string{"evidence:" + rec.ID}}}}
		_, hs, err := Adjudicate(scope, []ResultEnvelope{env}, []Record{rec}, at)
		if err != nil || len(hs) != 1 || hs[0].Decision.Verdict != tc.want || !hs[0].CurrentDecisionFor(scope) {
			t.Fatalf("decision %+v %v", hs, err)
		}
	}
	for _, mutate := range []func(*MatchedTrial){
		func(t *MatchedTrial) { t.Candidate.Samples-- },
		func(t *MatchedTrial) { t.Control.Failures++ },
		func(t *MatchedTrial) { t.Candidate.Failures = 1 },
		func(t *MatchedTrial) { t.Candidate.Unit = "1" },
		func(t *MatchedTrial) { t.ControlFirst = false },
		func(t *MatchedTrial) { t.Control.Input = cpkit.MustHash("different") },
		func(t *MatchedTrial) { t.Start = at.Add(-6 * time.Second) },
		func(t *MatchedTrial) { t.End = at.Add(time.Second) },
		func(t *MatchedTrial) { t.Candidate.Digest = t.Control.Digest },
		func(t *MatchedTrial) { t.Candidate.Value = "other" },
	} {
		bad := proof
		mutate(&bad.Trials[1])
		if _, err := bad.Evidence(change, at); err == nil {
			t.Fatalf("invalid proof %+v", bad)
		}
	}
}
