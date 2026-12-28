package workengine

import (
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/evidence"
	"go-sre-harness/internal/work"
)

type FailbackTrial struct {
	Target, TargetUID, TargetVersion string
	Diff                             action.FieldDiff
	Impaired                         evidence.MatchedTrial
	During, After                    evidence.RouteWindow
}

type ReviewTrial struct {
	Failback                                       *FailbackTrial `json:"failback,omitempty"`
	ActionID, IntentHash, TargetUID, TargetVersion string
	Diff                                           action.FieldDiff
	Exposures                                      int
	Trial                                          evidence.MatchedTrial
}

func (v ReviewTrial) valid(a action.Record, at time.Time) bool {
	return v.validFor(a, at, false)
}

func (v ReviewTrial) boundTo(a action.Record, at time.Time) bool {
	if a.Preflight == nil || a.Preflight.Preview == nil || len(a.Preflight.Preview.Diffs) != 1 {
		return false
	}
	return v.ActionID == a.ID && v.IntentHash == a.IntentHash && v.TargetUID == a.TargetUID &&
		v.TargetVersion == a.TargetVersion && v.Diff == a.Preflight.Preview.Diffs[0] &&
		!a.CreatedAt.IsZero() && !v.Trial.Start.Before(a.CreatedAt) && !v.Trial.End.After(at) && at.Sub(v.Trial.End) <= 45*time.Second
}
func (v ReviewTrial) validMitigation(a action.Record, at time.Time) bool {
	return v.Failback == nil && v.boundTo(a, at) && v.Trial.MitigationComparison(v.Diff.Before, v.Diff.After, v.Exposures)
}

func (v ReviewTrial) validFor(a action.Record, at time.Time, requireFailback bool) bool {
	if !v.boundTo(a, at) {
		return false
	}
	if !requireFailback {
		return v.Failback == nil && v.Trial.CleanCandidate(v.Diff.Before, v.Diff.After, v.Exposures)
	}
	p := v.Failback
	if p == nil || v.Exposures != 0 || p.Target != a.TargetRef || p.TargetUID != v.TargetUID || p.TargetVersion != v.TargetVersion || p.Diff != v.Diff {
		return false
	}
	prior, current := p.Impaired, v.Trial
	if !prior.CleanCandidate(v.Diff.Before, v.Diff.After, p.During.Exposures) || !current.CleanComparison(v.Diff.Before, v.Diff.After) || prior.End.After(current.Start) || at.Sub(prior.Start) > 10*time.Minute {
		return false
	}
	for _, unit := range []string{prior.Candidate.Unit, prior.Control.Unit} {
		if unit == current.Candidate.Unit || unit == current.Control.Unit {
			return false
		}
	}
	return prior.Candidate.Input == current.Candidate.Input && prior.Candidate.Digest == current.Candidate.Digest && prior.Control.Digest == current.Control.Digest &&
		prior.Candidate.Samples == current.Candidate.Samples &&
		p.During.Protected() && p.During.Requests == prior.Candidate.Samples && p.During.Start.Equal(prior.Start) && p.During.End.Equal(prior.End) &&
		p.After.PrimaryHealthy() && p.After.Requests == current.Candidate.Samples && p.After.Start.Equal(current.Start) && p.After.End.Equal(current.End)
}

// SupportsTrial verifies evidence for a scoped intervention. It confers no vote or dispatch authority.
func (g ReviewGrant) SupportsTrial(w work.Work, a action.Record, obs ReviewEvidence, now time.Time) bool {
	if !g.permits(w, a, obs, now) || obs.Trial == nil {
		return false
	}
	switch w.Kind {
	case work.KindIncident:
		return !w.Template.RequireFailback && obs.Trial.validMitigation(a, obs.ObservedAt)
	case work.KindRequest:
		return w.Template.RequireFailback && obs.Trial.validFor(a, obs.ObservedAt, true)
	default:
		return false
	}
}

func (r ModelReviewer) permits(w work.Work, a action.Record, obs ReviewEvidence) bool {
	if !r.authorized(w, a) || !obs.valid(time.Now()) {
		return false
	}
	if w.Kind == work.KindIncident && r.RequireMitigationTrial {
		return !w.Template.RequireFailback && obs.Trial != nil && obs.Trial.validMitigation(a, obs.ObservedAt)
	}
	if obs.Trial == nil {
		return !w.Template.RequireFailback && (w.Kind == work.KindIncident || !r.RequireCorrectionTrial)
	}
	if w.Template.RequireFailback {
		return obs.Trial.validFor(a, obs.ObservedAt, true)
	}
	return obs.Trial.valid(a, obs.ObservedAt)
}

func (v ReviewTrial) failedMitigation(a action.Record, at time.Time) bool {
	return v.Failback == nil && v.boundTo(a, at) && v.Trial.Candidate.Failures > 0 && v.Trial.MitigationMeasured(v.Diff.Before, v.Diff.After, v.Exposures)
}

func (r ModelReviewer) rejectionEvidence(w work.Work, a action.Record, obs ReviewEvidence) *action.TrialFailure {
	if !r.RequireMitigationTrial || w.Kind != work.KindIncident || w.Template.RequireFailback || !r.authorized(w, a) || !obs.valid(time.Now()) || obs.Trial == nil || !obs.Trial.failedMitigation(a, obs.ObservedAt) {
		return nil
	}
	trial := obs.Trial.Trial
	return &action.TrialFailure{Field: obs.Trial.Diff.Field, Samples: trial.Candidate.Samples, ControlFailures: trial.Control.Failures, CandidateFailures: trial.Candidate.Failures}
}
