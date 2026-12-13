package action

import (
	"context"
	"time"

	"go-sre-harness/internal/outcome"
)

type RegressionChecker interface {
	AssessChange(context.Context, Record, time.Time) (outcome.Verdict, string)
}

func (rt *Runtime) assessChange(ctx context.Context, r *Record, now time.Time) {
	if r.CompensatesID != "" || r.DispatchClass != ConfirmedApplied || r.EffectEval.Verdict != outcome.Satisfied || r.Inspect == nil || r.Inspect.Ready == nil || !*r.Inspect.Ready {
		r.ReadySince = nil
		return
	}
	exec, ok := rt.Registry.Lookup(r.ActionName)
	if !ok || !matchesExecutor(*r, exec) {
		return
	}
	guard, ok := exec.(RegressionChecker)
	if !ok {
		return
	}
	if r.ReadySince == nil {
		r.ReadySince = &now
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	verdict, reason := guard.AssessChange(ctx, *r, now)
	if reason != "" {
		r.EffectEval.Reasons = append(r.EffectEval.Reasons, reason)
	}
	r.EffectEval.Verdict = verdict
	r.RecommendCompensation = verdict == outcome.NotSatisfied && exec.Descriptor().Compensation != ""
}
