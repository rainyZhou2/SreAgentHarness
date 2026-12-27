package orchestration

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/work"
	"go-sre-harness/internal/world"
)

const recheckID = "correction_recheck"

type ProbeWindow struct {
	Start, End                    time.Time
	Requests, Failures, Exposures int
}

type RecheckSample struct {
	Baseline, Replay ProbeWindow
}

func buildCorrectionGoal(src work.Work, proof, title string, requested *outcome.Spec, failback bool) (*outcome.Spec, error) {
	original := src.Goal.Success
	if original == nil || requested == nil || requested.StableFor <= 0 || requested.StableFor < original.StableFor || proof == "" {
		return nil, fmt.Errorf("%w: stable business acceptance required", work.ErrInvalid)
	}
	check := *requested
	check.StableFor = original.StableFor
	digest, err := cpkit.Hash(check)
	if err != nil || digest != original.Hash() {
		return nil, fmt.Errorf("%w: correction must retain incident objectives", work.ErrInvalid)
	}
	raw, err := json.Marshal(requested)
	if err != nil {
		return nil, err
	}
	var goal outcome.Spec
	if err = json.Unmarshal(raw, &goal); err != nil {
		return nil, err
	}
	id := cpkit.MustHash([]string{src.TenantID, src.ID, proof, work.ImprovementTitleKey(title)})
	fresh := min(goal.StableFor.D()/2, time.Minute)
	if fresh <= 0 || src.Goal.PrimarySubject() == "" {
		return nil, fmt.Errorf("%w: invalid correction window or subject", work.ErrInvalid)
	}
	subject := src.Goal.PrimarySubject()
	objective, prefix := recheckID, "recheck_"
	if failback {
		subject = src.Goal.FailbackSubject()
		if subject == "" {
			return nil, fmt.Errorf("%w: unambiguous failback subject required", work.ErrInvalid)
		}
		objective, prefix = work.FailbackObjectiveID, "failback_"
	}
	goal.AllOf = append(goal.AllOf, outcome.Objective{ID: objective, Kind: outcome.KindState, TargetRef: subject, State: &outcome.StateExpr{Predicate: prefix + id[7:], Equals: "passed"}, Freshness: cpkit.Duration(fresh)})
	if err := goal.Normalize(); err != nil {
		return nil, err
	}
	return &goal, nil
}

func (p ProbeWindow) valid() bool {
	return p.Start.Before(p.End) && p.Requests >= 20 && p.Requests <= 1000000 && p.Failures >= 0 && p.Failures <= p.Requests && p.Exposures >= 0 && p.Exposures <= p.Requests
}

// RecheckFact accepts observations from a trusted probe. A failed replay
// supersedes earlier passing samples even before the freshness limit.
func RecheckFact(w work.Work, a action.Record, r RecheckSample, now time.Time) (world.Fact, error) {
	var zero world.Fact
	if w.Template.RequireFailback || w.Status != work.StatusVerifying || w.Goal.Success == nil || w.Goal.Labels["source_work"] == "" || w.Goal.Labels["improvement"] != "true" ||
		a.ID == "" || a.TenantID != w.TenantID || a.WorkID != w.ID || a.Generation != w.Generation || a.DryRun || a.State != action.StateVerified || a.Inspect == nil || a.Inspect.Applied == nil || !*a.Inspect.Applied || a.UpdatedAt.IsZero() {
		return zero, fmt.Errorf("%w: verified corrective action required", work.ErrInvalid)
	}
	b, p := r.Baseline, r.Replay
	if !b.valid() || !p.valid() || b.Start.Before(a.UpdatedAt) || p.Start.Before(b.End) || p.End.After(now) {
		return zero, fmt.Errorf("%w: invalid probe windows", work.ErrInvalid)
	}
	for _, o := range w.Goal.Success.AllOf {
		if o.ID != recheckID || o.Optional || o.Kind != outcome.KindState || o.State == nil || !strings.HasPrefix(o.State.Predicate, "recheck_") || o.State.Equals != "passed" || o.Freshness <= 0 || now.Sub(p.End) > o.Freshness.D() {
			continue
		}
		value := "failed"
		if b.Failures == 0 && b.Exposures == 0 && p.Exposures > 0 && p.Failures == 0 {
			value = "passed"
		}
		ref, err := cpkit.Hash(struct {
			Action string
			Sample RecheckSample
		}{a.ID, r})
		if err != nil {
			return zero, fmt.Errorf("%w: invalid probe evidence", work.ErrInvalid)
		}
		return world.Fact{TenantID: w.TenantID, SubjectRef: o.TargetRef, Predicate: o.State.Predicate,
			Value: value, Source: "correction-probe", TrustTier: world.TrustFirstParty,
			ObservedAt: p.End, ValidFrom: p.End, EvidenceRef: ref}, nil
	}
	return zero, fmt.Errorf("%w: missing or stale recheck objective", work.ErrInvalid)
}
