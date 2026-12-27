package orchestration

import (
	"context"
	"strings"
	"testing"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/work"
)

type validateRollback struct{ *rollback }

func (r validateRollback) Preflight(ctx context.Context, p action.Plan) (action.PreflightResult, error) {
	if p.Generation == 1 {
		return action.PreflightResult{InvalidArguments: true, Reasons: []string{"malformed input"}}, nil
	}
	return r.rollback.Preflight(ctx, p)
}

func TestReassessmentStartsFreshRunAndRequiresApproval(t *testing.T) {
	h := newHarness(t, domain.RiskR2)
	reg := action.NewRegistry()
	if err := reg.Register(validateRollback{h.exec}); err != nil {
		t.Fatal(err)
	}
	h.acts.Registry = reg
	tpl := mitigateTemplate()
	tpl.Stages[1].Action.ReassessInvalidProposal = true
	catalog, err := NewCatalog([]work.Template{tpl})
	if err != nil {
		t.Fatal(err)
	}
	h.svc.Catalog = catalog
	w := h.create("mitigate", nil)
	h.settle(w.ID, work.StatusActive)
	h.runs.finishAll(rcaResult, true)
	w = h.settle(w.ID, work.StatusBlocked, work.StatusFailed)
	if w.Generation != 2 || w.Replans != 1 || h.runs.started() != 2 || h.exec.calls != 0 {
		t.Fatalf("status=%s generation=%d runs=%d calls=%d reason=%q", w.Status, w.Generation, h.runs.started(), h.exec.calls, w.Reason)
	}
	if !strings.Contains(h.runs.runs[h.runs.order[1]].req.Goal, "malformed proposal arguments") {
		t.Fatal("missing reassessment feedback")
	}
	h.runs.finishAll(rcaResult, true)
	w = h.settle(w.ID, work.StatusWaiting, work.StatusFailed, work.StatusBlocked)
	acts, err := h.store.ListActions(h.ctx, "t1", w.ID)
	if err != nil || len(acts) != 2 || acts[0].State != action.StateRejected || acts[1].State != action.StateWaitingApproval || acts[1].RunID == acts[0].RunID || h.exec.calls != 0 {
		t.Fatalf("approval not isolated: %s actions=%d err=%v", w.Status, len(acts), err)
	}
}

func TestOperatorReplanAfterRejectedPreflight(t *testing.T) {
	h := newHarness(t, domain.RiskR2)
	reg := action.NewRegistry()
	if err := reg.Register(validateRollback{h.exec}); err != nil {
		t.Fatal(err)
	}
	h.acts.Registry = reg
	w := h.create("mitigate", nil)
	h.settle(w.ID, work.StatusActive)
	h.runs.finishAll(rcaResult, true)
	w = h.settle(w.ID, work.StatusBlocked)
	if w.Status != work.StatusBlocked || w.Stage != 1 || w.Replans != 0 {
		t.Fatalf("unexpected initial state %s %d", w.Status, w.Stage)
	}
	next, err := h.svc.Command(h.ctx, CommandRequest{TenantID: w.TenantID, WorkID: w.ID, ActorID: "operator", ExpectedVersion: w.Version, Type: work.CmdReplan, IdempotencyKey: "new-assessment"})
	if err != nil || next.Stage != 0 || next.Generation != 2 {
		t.Fatalf("no new proposal stage: stage=%d gen=%d err=%v", next.Stage, next.Generation, err)
	}
	h.settle(w.ID, work.StatusActive)
	if h.exec.calls != 0 || h.runs.started() != 2 {
		t.Fatalf("executed %d runs %d", h.exec.calls, h.runs.started())
	}
}

func TestReassessmentRequiresAdjacentModelArguments(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*work.Template)
	}{
		{"fixed", func(tpl *work.Template) { tpl.Stages[1].Action.Args = []byte(`{"to":"v1"}`) }},
		{"missing source", func(tpl *work.Template) {
			tpl.Stages[1].Action.Name = "deployment.rollback"
			tpl.Stages[1].Action.FromProposal = ""
		}},
		{"skips stage", func(tpl *work.Template) {
			extra := tpl.Stages[0]
			extra.ID = "second"
			tpl.Stages = []work.Stage{tpl.Stages[0], extra, tpl.Stages[1], tpl.Stages[2]}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tpl := mitigateTemplate()
			tpl.Stages[1].Action.ReassessInvalidProposal = true
			tc.mutate(&tpl)
			if err := tpl.Normalize(); err == nil || !strings.Contains(err.Error(), "reassessment") {
				t.Fatalf("unexpected validation: %v", err)
			}
		})
	}
}
