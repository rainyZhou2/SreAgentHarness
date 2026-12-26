package workengine

import (
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/evidence"
	"go-sre-harness/internal/work"
)

type ReviewTrial struct {
	ActionID, IntentHash, TargetUID, TargetVersion string
	Diff                                           action.FieldDiff
	Exposures                                      int
	Trial                                          evidence.MatchedTrial
}

func (v ReviewTrial) valid(a action.Record, at time.Time) bool {
	if a.Preflight == nil || a.Preflight.Preview == nil || len(a.Preflight.Preview.Diffs) != 1 {
		return false
	}
	return v.ActionID == a.ID && v.IntentHash == a.IntentHash && v.TargetUID == a.TargetUID &&
		v.TargetVersion == a.TargetVersion && v.Diff == a.Preflight.Preview.Diffs[0] &&
		!a.CreatedAt.IsZero() && !v.Trial.Start.Before(a.CreatedAt) && !v.Trial.End.After(at) && at.Sub(v.Trial.End) <= 45*time.Second &&
		v.Trial.CleanCandidate(v.Diff.Before, v.Diff.After, v.Exposures)
}
func (r ModelReviewer) permits(w work.Work, a action.Record, obs ReviewEvidence) bool {
	if !r.authorized(w, a) || !obs.valid(time.Now()) {
		return false
	}
	if obs.Trial == nil {
		return w.Kind == work.KindIncident || !r.RequireCorrectionTrial
	}
	return obs.Trial.valid(a, obs.ObservedAt)
}
