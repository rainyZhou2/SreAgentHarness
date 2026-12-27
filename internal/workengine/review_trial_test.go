package workengine

import (
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/evidence"
)

func TestReviewCandidateEvidence(t *testing.T) {
	now := time.Now().UTC()
	a := action.Record{Plan: action.Plan{ID: "id", IntentHash: "intent", TargetUID: "uid", TargetVersion: "rev", CreatedAt: now.Add(-time.Minute)}}
	d := action.FieldDiff{Field: "setting", Before: "old", After: "new"}
	a.Preflight = &action.PreflightResult{Preview: &action.ChangePreview{Diffs: []action.FieldDiff{d}}}
	input := "sha256:" + strings.Repeat("a", 64)
	v := ReviewTrial{ActionID: a.ID, IntentHash: a.IntentHash, TargetUID: a.TargetUID, TargetVersion: a.TargetVersion, Diff: d, Exposures: 10,
		Trial: evidence.MatchedTrial{Start: now.Add(-10 * time.Second), End: now.Add(-time.Second),
			Candidate: evidence.TrialArm{Value: d.After, Unit: "one", Input: input, Digest: "sha256:" + strings.Repeat("b", 64), Samples: 20},
			Control:   evidence.TrialArm{Value: d.Before, Unit: "two", Input: input, Digest: "sha256:" + strings.Repeat("c", 64), Samples: 20}}}
	if !v.valid(a, now) {
		t.Fatal("matched trial rejected")
	}
	impaired := v
	impaired.Trial.Control.Failures = 10
	if !impaired.validMitigation(a, now) || impaired.valid(a, now) {
		t.Fatal("mitigation and prevention trial conditions must be distinct")
	}
	negative := impaired
	negative.Trial.Candidate.Failures = negative.Trial.Control.Failures
	if !negative.failedMitigation(a, now) || negative.validMitigation(a, now) {
		t.Fatal("matched failure must allow rejection only")
	}
	negative.Trial.Control.Unit = negative.Trial.Candidate.Unit
	if negative.failedMitigation(a, now) {
		t.Fatal("unmatched failure must not influence a vote")
	}
	for _, bad := range []func(*ReviewTrial){
		func(r *ReviewTrial) { r.Trial.Candidate.Failures++ },
		func(r *ReviewTrial) { r.Trial.Control.Failures = 0 },
		func(r *ReviewTrial) { r.Exposures = 9 },
		func(r *ReviewTrial) { r.TargetVersion = "stale" },
		func(r *ReviewTrial) { r.Trial.Control.Input = "other" },
		func(r *ReviewTrial) { r.Trial.Control.Unit = r.Trial.Candidate.Unit },
		func(r *ReviewTrial) { r.Failback = &FailbackTrial{} },
	} {
		x := impaired
		bad(&x)
		if x.validMitigation(a, now) {
			t.Fatalf("accepted %+v", x)
		}
	}
	for _, bad := range []func(*ReviewTrial){
		func(r *ReviewTrial) { r.ActionID = "other" }, func(r *ReviewTrial) { r.IntentHash = "" }, func(r *ReviewTrial) { r.TargetUID = "" }, func(r *ReviewTrial) { r.TargetVersion = "previous" },
		func(r *ReviewTrial) { r.Exposures = 0 }, func(r *ReviewTrial) { r.Exposures = 21 }, func(r *ReviewTrial) { r.Diff.Field = "other" },
		func(r *ReviewTrial) { r.Trial.Start = now.Add(-2 * time.Minute) }, func(r *ReviewTrial) { r.Trial.End = now.Add(time.Second) },
		func(r *ReviewTrial) { r.Trial.Candidate.Unit = "two" }, func(r *ReviewTrial) { r.Trial.Candidate.Failures = 1 }, func(r *ReviewTrial) { r.Trial.Control.Failures = 1 },
		func(r *ReviewTrial) { r.Trial.Candidate.Input = "" }, func(r *ReviewTrial) { r.Trial.Control.Samples-- }, func(r *ReviewTrial) { r.Trial.Candidate.Digest = r.Trial.Control.Digest },
	} {
		x := v
		bad(&x)
		if x.valid(a, now) {
			t.Fatalf("accepted %+v", x)
		}
	}
}

func TestFailbackReviewRequiresTwoMatchedConditions(t *testing.T) {
	now := time.Now().UTC()
	d := action.FieldDiff{Field: "route", Before: "standby", After: "smart"}
	a := action.Record{Plan: action.Plan{ID: "x", CreatedAt: now.Add(-time.Minute), TargetRef: "cfg://a", IntentHash: "h", TargetUID: "u", TargetVersion: "v"}, Preflight: &action.PreflightResult{Preview: &action.ChangePreview{Diffs: []action.FieldDiff{d}}}}
	trial := func(n string, end time.Time) evidence.MatchedTrial {
		input := "sha256:" + strings.Repeat("a", 64)
		return evidence.MatchedTrial{Start: end.Add(-time.Second), End: end, Candidate: evidence.TrialArm{Unit: n + "1", Value: d.After, Samples: 24, Input: input, Digest: "sha256:" + strings.Repeat("b", 64)}, Control: evidence.TrialArm{Unit: n + "2", Value: d.Before, Samples: 24, Input: input, Digest: "sha256:" + strings.Repeat("c", 64)}}
	}
	impaired, healthy := trial("old", now.Add(-2*time.Minute)), trial("new", now.Add(-5*time.Second))
	v := ReviewTrial{ActionID: "x", IntentHash: "h", TargetUID: "u", TargetVersion: "v", Diff: d, Trial: healthy}
	proof := FailbackTrial{Target: a.TargetRef, TargetUID: "u", TargetVersion: "v", Diff: d, Impaired: impaired, During: evidence.RouteWindow{Start: impaired.Start, End: impaired.End, Requests: 24, Exposures: 24, FallbackOK: 24}, After: evidence.RouteWindow{Start: healthy.Start, End: healthy.End, Requests: 24, PrimaryOK: 24}}
	v.Failback = &proof
	if !v.validFor(a, now, true) || v.validFor(a, now, false) {
		t.Fatal("invalid mode binding")
	}
	for i := range 7 {
		bad := proof
		v.Failback = &bad
		switch i {
		case 0:
			bad.After.PrimaryOK--
		case 1:
			bad.TargetUID = "other"
		case 2:
			bad.Impaired.Candidate.Input = ""
		case 3:
			bad.During.Exposures = 0
		case 4:
			bad.After.Start = now
		case 5:
			bad.Impaired.Control.Unit = healthy.Candidate.Unit
		case 6:
			v.Failback = nil
		}
		if v.validFor(a, now, true) {
			t.Fatalf("unsafe approval %d", i)
		}
	}
}
