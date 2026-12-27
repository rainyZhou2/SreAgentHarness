package orchestration

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/evidence"
	"go-sre-harness/internal/work"
)

func experimentFinding(h evidence.Hypothesis, scope evidence.DecisionScope, ledger []evidence.Record, now time.Time) (evidence.Record, bool) {
	if h.Category != evidence.CatRootCause || h.Decision == nil || h.Decision.Verdict != evidence.DecisionConfirmed || !h.ValidDecisionFor(scope, ledger, now) {
		return evidence.Record{}, false
	}
	for _, rec := range ledger {
		if rec.SourceType == evidence.SourceExperiment && len(rec.Claims) == 1 && rec.Claims[0] == h.Statement && slices.Contains(h.Decision.AcceptedEvidenceRefs, "evidence:"+rec.ID) {
			return rec, true
		}
	}
	return evidence.Record{}, false
}

// OpenCorrection re-reads the current verdict. A model cannot supply the
// finding, the change preview, or the authorization for the follow-up.
func (s *Service) OpenCorrection(ctx context.Context, tenant, incident, claim, actor string, it Improvement) (work.Work, error) {
	var zero work.Work
	w, err := s.Store.GetWork(ctx, tenant, incident)
	if err != nil {
		return zero, err
	}
	if w.Kind != work.KindIncident || w.Status != work.StatusSucceeded || claim == "" || it.Kind != "" && it.Kind != work.KindRequest || it.Success == nil || it.Success.StableFor.D() <= 0 || it.Template == "" || strings.TrimSpace(actor) == "" {
		return zero, fmt.Errorf("%w: verified incident and stable correction goal required", work.ErrInvalid)
	}
	hs, err := s.Store.ListHypotheses(ctx, tenant, incident)
	if err != nil {
		return zero, err
	}
	ledger, err := s.Store.ListEvidence(ctx, tenant, incident, evidence.MaxDecisionEvidence)
	if err != nil {
		return zero, err
	}
	scope := evidence.DecisionScope{TenantID: tenant, WorkID: incident, Generation: w.Generation}
	for _, h := range hs {
		if h.Key != claim {
			continue
		}
		rec, ok := experimentFinding(h, scope, ledger, s.Clock.Now().UTC())
		if !ok {
			break
		}
		if s.Catalog == nil {
			return zero, fmt.Errorf("%w: missing correction catalog", work.ErrInvalid)
		}
		tpl, ok := s.Catalog.Get(it.Template)
		if !ok {
			return zero, fmt.Errorf("%w: unknown correction template", work.ErrInvalid)
		}
		it.Success, err = buildCorrectionGoal(w, rec.ID, it.Title, it.Success, tpl.RequireFailback)
		if err != nil {
			return zero, err
		}
		it.Why = fmt.Sprintf("Verified finding %s: %s %s. %s", rec.ID, h.Statement, rec.Summary, it.Why)
		batch, err := s.CreateImprovements(ctx, w, actor, []Improvement{it})
		if err != nil {
			return zero, err
		}
		if len(batch) != 1 {
			return zero, fmt.Errorf("%w: missing correction", work.ErrInvalid)
		}
		if batch[0].Goal.Success == nil || batch[0].Goal.Success.Hash() != it.Success.Hash() || batch[0].Template.ID != it.Template {
			return zero, fmt.Errorf("%w: existing improvement has different acceptance or template", work.ErrInvalid)
		}
		return batch[0], nil
	}
	return zero, fmt.Errorf("%w: no current controlled finding", evidence.ErrInvalid)
}

func boundCorrection(parent, child work.Work, proof string) bool {
	if parent.Kind != work.KindIncident || parent.Status != work.StatusSucceeded || parent.TenantID != child.TenantID || child.Kind != work.KindRequest || child.Goal.Labels["source_work"] != parent.ID || child.Goal.Labels["improvement"] != "true" || parent.Goal.Success == nil || child.Goal.Success == nil {
		return false
	}
	requested := *parent.Goal.Success
	requested.StableFor = child.Goal.Success.StableFor
	want, err := buildCorrectionGoal(parent, proof, child.Title, &requested, child.Template.RequireFailback)
	return err == nil && want.Hash() == child.Goal.Success.Hash()
}

func (s *Service) CorrectionProof(ctx context.Context, child work.Work, a action.Record) (evidence.Record, error) {
	var zero evidence.Record
	tenant, id := child.TenantID, child.Goal.Labels["source_work"]
	if id == "" || a.WorkID != child.ID || a.TenantID != tenant || a.Generation != child.Generation || a.Preflight == nil || a.Preflight.Preview == nil || len(a.Preflight.Preview.Diffs) != 1 {
		return zero, fmt.Errorf("%w: unbound correction", work.ErrInvalid)
	}
	parent, err := s.Store.GetWork(ctx, tenant, id)
	if err != nil {
		return zero, err
	}
	hs, err := s.Store.ListHypotheses(ctx, tenant, id)
	if err != nil {
		return zero, err
	}
	ledger, err := s.Store.ListEvidence(ctx, tenant, id, evidence.MaxDecisionEvidence)
	if err != nil {
		return zero, err
	}
	scope := evidence.DecisionScope{TenantID: tenant, WorkID: id, Generation: parent.Generation}
	for _, h := range hs {
		rec, ok := experimentFinding(h, scope, ledger, s.Clock.Now().UTC())
		if !ok || !boundCorrection(parent, child, rec.ID) {
			continue
		}
		actionID, ok := strings.CutPrefix(rec.SourceRef, fmt.Sprintf("experiment:%d:", scope.Generation))
		if !ok || actionID == "" {
			break
		}
		prior, err := s.Store.GetAction(ctx, tenant, actionID)
		if err != nil {
			return zero, err
		}
		change, err := verifiedChange(parent, prior)
		if err != nil {
			return zero, err
		}
		d := a.Preflight.Preview.Diffs[0]
		if prior.TargetUID == a.TargetUID && change.Target == a.TargetRef && change.Field == d.Field && change.After == d.Before && change.Before != d.After {
			return rec, nil
		}
	}
	return zero, fmt.Errorf("%w: correction is not bound to a current intervention", evidence.ErrInvalid)
}
