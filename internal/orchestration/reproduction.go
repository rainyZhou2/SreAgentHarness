package orchestration

import (
	"context"
	"fmt"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/evidence"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/work"
)

func verifiedChange(w work.Work, a action.Record) (evidence.Intervention, error) {
	if a.DryRun || w.Status != work.StatusSucceeded ||
		a.TenantID != w.TenantID || a.WorkID != w.ID || a.Generation != w.Generation || a.State != action.StateVerified ||
		a.Inspect == nil || a.Inspect.Applied == nil || !*a.Inspect.Applied ||
		a.Preflight == nil || !a.Preflight.Allowed || a.Preflight.Preview == nil || len(a.Preflight.Preview.Diffs) != 1 {
		return evidence.Intervention{}, fmt.Errorf("%w: a single verified intervention is required", evidence.ErrInvalid)
	}
	d := a.Preflight.Preview.Diffs[0]
	return evidence.Intervention{Scope: evidence.DecisionScope{TenantID: w.TenantID, WorkID: w.ID, Generation: w.Generation},
		ActionID: a.ID, Target: a.TargetRef, Field: d.Field, Before: d.Before, After: d.After, VerifiedAt: a.UpdatedAt}, nil
}

func matchesFailureObjective(w work.Work, p evidence.Reproduction) bool {
	if w.Kind != work.KindIncident || w.Goal.Success == nil || !(p.ObservedRatio > 0 && p.ObservedRatio <= 1) {
		return false
	}
	for _, o := range w.Goal.Success.AllOf {
		if o.ID != p.Objective || o.Kind != outcome.KindMetric || o.Metric == nil {
			continue
		}
		m := o.Metric
		if m.Operator != outcome.OpLTE || !(m.Threshold >= 0 && p.ObservedRatio > m.Threshold) {
			return false
		}
		for _, trial := range p.Trials {
			a := trial.Candidate
			if a.Samples <= 0 || float64(a.Failures)/float64(a.Samples) <= m.Threshold {
				return false
			}
		}
		return true
	}
	return false
}

// RecordReproduction accepts measurements from the trusted experiment runner,
// never a model verdict.
func (s *Service) RecordReproduction(ctx context.Context, tenant, actionID string, proof evidence.Reproduction) (evidence.Hypothesis, error) {
	var zero evidence.Hypothesis
	a, err := s.Store.GetAction(ctx, tenant, actionID)
	if err != nil {
		return zero, err
	}
	w, err := s.Store.GetWork(ctx, tenant, a.WorkID)
	if err != nil {
		return zero, err
	}
	c, err := verifiedChange(w, a)
	if err != nil {
		return zero, err
	}
	if !matchesFailureObjective(w, proof) {
		return zero, fmt.Errorf("%w: experiment must reproduce a breached error ratio objective", evidence.ErrInvalid)
	}
	now := s.Clock.Now().UTC()
	rec, err := proof.Evidence(c, now)
	if err != nil {
		return zero, err
	}
	env := evidence.ResultEnvelope{Status: "COMPLETED", AgentRole: "controlled-experiment", RunID: rec.ID,
		Hypotheses: []evidence.ResultHypothesis{{Category: evidence.CatRootCause, Statement: rec.Claims[0], Supports: []string{"evidence:" + rec.ID}}}}
	syn, hs, err := evidence.Adjudicate(c.Scope, []evidence.ResultEnvelope{env}, []evidence.Record{rec}, rec.CapturedAt)
	if err != nil {
		return zero, err
	}
	if len(hs) != 1 || hs[0].Decision == nil || hs[0].Decision.Verdict != evidence.DecisionConfirmed {
		return zero, fmt.Errorf("%w: experiment inconclusive", evidence.ErrInvalid)
	}
	_, _, err = s.Store.ApplyCommand(ctx, work.Mutation{TenantID: tenant, WorkID: w.ID, ExpectedVersion: w.Version, Now: now, ActorType: "system", ActorID: env.AgentRole,
		Command:          &work.CommandRecord{Key: "reproduction:" + actionID, Type: "record_reproduction", RequestHash: rec.ContentHash},
		DecisionEvidence: &rec, Findings: syn.Findings, Hypotheses: hs,
		Events: []work.NewEvent{{Type: "work.reproduction_measured", Payload: map[string]any{"action_id": actionID, "evidence_id": rec.ID, "measurements": proof}}}})
	if err != nil {
		return zero, err
	}
	stored, err := s.Store.ListHypotheses(ctx, tenant, w.ID)
	if err != nil {
		return zero, err
	}
	ledger, err := s.Store.ListEvidence(ctx, tenant, w.ID, evidence.MaxDecisionEvidence)
	if err != nil {
		return zero, err
	}
	for _, h := range stored {
		if h.Key == hs[0].Key && h.ValidDecisionFor(c.Scope, ledger, now) && h.Decision.Verdict == evidence.DecisionConfirmed {
			return h, nil
		}
	}
	return zero, fmt.Errorf("%w: experiment decision is not current", evidence.ErrInvalid)
}
