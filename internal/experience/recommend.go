package experience

import (
	"context"
	"slices"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/work"
)

type History interface {
	GetWork(context.Context, string, string) (work.Work, error)
	IncidentReport(context.Context, Query) (Report, error)
}

type Advisor struct {
	Store History
	Clock cpkit.Clock
}

func (a Advisor) Match(ctx context.Context, p action.Plan) (*action.Recommendation, error) {
	w, err := a.Store.GetWork(ctx, p.TenantID, p.WorkID)
	if err != nil {
		return nil, err
	}
	stage, ok := w.CurrentStage()
	if !ok || w.TenantID != p.TenantID || w.ParentID != "" || w.Generation != p.Generation || w.Status != work.StatusActive ||
		w.Goal.Constraints.ProductionWrites != work.WritesPreauthorized || w.Goal.Success == nil || len(w.Goal.SubjectRefs) == 0 ||
		stage.ID != p.StageID || stage.Action == nil || stage.Action.FromProposal == "" || !slices.Contains(stage.Action.Allowed, p.ActionName) ||
		!slices.Contains(w.Goal.SubjectRefs, p.TargetRef) || w.Template.RepeatFrom != "" || (w.Kind != work.KindIncident && w.Kind != work.KindAIInfra) {
		return nil, nil
	}
	subjects := slices.Clone(w.Goal.SubjectRefs)
	slices.Sort(subjects)
	templateHash, goalHash := cpkit.MustHash(w.Template), w.Goal.Success.Hash()
	now := a.Clock.Now()
	report, err := a.Store.IncidentReport(ctx, Query{Tenant: p.TenantID, Kind: w.Kind, Subject: p.TargetRef, From: now.Add(-90 * 24 * time.Hour), Through: now, Visible: func(s Sample) bool {
		if s.Template != w.Template.ID || s.TemplateVersion != w.Template.Version || s.WorkID == w.ID || s.TemplateHash != templateHash || s.GoalHash != goalHash {
			return false
		}
		refs := slices.Clone(s.Subjects)
		slices.Sort(refs)
		return slices.Equal(refs, subjects)
	}})
	if err != nil {
		return nil, err
	}
	return report.match(p), nil
}

func (r Report) match(p action.Plan) *action.Recommendation {
	if r.Incomplete > 0 || p.ArgsHash == "" || p.DescriptorHash == "" {
		return nil
	}
	for _, g := range r.Recommendations {
		if g.Action != p.ActionName || g.Version != p.ActionVersion || g.Target != p.TargetRef || g.unreviewed || g.Verified != g.Samples {
			continue
		}
		proof := g.patterns[[3]string{p.ArgsHash, p.DescriptorHash, string(p.Risk)}]
		if proof != nil && proof.Samples >= 3 && len(proof.Revisions) == 3 {
			return proof
		}
	}
	return nil
}
