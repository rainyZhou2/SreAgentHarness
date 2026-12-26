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
