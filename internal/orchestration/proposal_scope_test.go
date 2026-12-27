package orchestration

import (
	"strings"
	"testing"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/work"
)

func TestProposalScope(t *testing.T) {
	a := &work.ActionSpec{FromProposal: "inspect", Allowed: []string{"scale"}, TargetByAction: map[string]work.ActionTarget{"scale": {Subject: "service://a/b", Candidates: []string{"deployment://a/b", "deployment://a/c"}}}}
	tpl := work.Template{Stages: []work.Stage{{Type: work.StageAction, Action: a}}}
	scope := []string{"service://a/b", "deployment://a/c"}
	if proposalScope(tpl, "other", scope) != "" {
		t.Fatal("unrelated stage")
	}
	got := proposalScope(tpl, "inspect", scope)
	if strings.Contains(got, "deployment://a/b") || proposalScope(tpl, "inspect", scope[:1]) != "" {
		t.Fatal("leaked sibling target")
	}
	if !strings.Contains(got, "deployment://a/c") || !strings.Contains(got, "scale") || !strings.Contains(got, "trust=T4") {
		t.Fatalf("scope %q", got)
	}
}

func TestReplanObservationScope(t *testing.T) {
	const target = "deployment://ops/cart"
	var actions []action.Record
	for _, r := range []action.Plan{
		{Generation: 2, ActionName: "scale", TargetRef: target, Args: []byte(`{"private":"hidden"}`)},
		{Generation: 1, ActionName: "old", TargetRef: target},
		{Generation: 2, ActionName: "hidden", TargetRef: "deployment://ops/other"},
	} {
		actions = append(actions, action.Record{Plan: r, State: action.StateVerified})
	}
	got := priorMitigations(3, actions, []string{target})
	if !strings.Contains(got, "scale") || strings.Contains(got, "hidden") || strings.Contains(got, "old") || priorMitigations(1, actions, nil) != "" {
		t.Fatal(got)
	}
}

func TestReassessmentRequiresUnexecutedInvalidProposal(t *testing.T) {
	spec := &work.ActionSpec{FromProposal: "inspect", ReassessInvalidProposal: true}
	w := work.Work{Stage: 1, Generation: 1, Template: work.Template{Stages: []work.Stage{{ID: "inspect", Type: work.StageAgents}, {ID: "apply", Type: work.StageAction, Action: spec}}}}
	a := action.Record{State: action.StateRejected, Plan: action.Plan{Generation: 1, RunID: "run", StageID: "apply", TargetRef: "target"}, Preflight: &action.PreflightResult{InvalidArguments: true}}
	if !canReassess(&w, a) {
		t.Fatal("expected one fresh assessment")
	}
	for _, change := range []func(*work.Work, *action.Record){
		func(w *work.Work, a *action.Record) { w.Replans = 1 },
		func(w *work.Work, a *action.Record) { w.Stage = 0 },
		func(w *work.Work, a *action.Record) { a.Generation = 2 },
		func(w *work.Work, a *action.Record) { a.MayHaveDispatched = true },
		func(w *work.Work, a *action.Record) { a.ApprovalLog = []action.Approval{{Decision: "rejected"}} },
		func(w *work.Work, a *action.Record) { a.Preflight = nil },
		func(w *work.Work, a *action.Record) { a.Preflight = &action.PreflightResult{Allowed: true} },
		func(w *work.Work, a *action.Record) { a.Preflight = &action.PreflightResult{} },
		func(w *work.Work, a *action.Record) { a.State = action.StateFailed },
	} {
		task, record := w, a
		change(&task, &record)
		if canReassess(&task, record) {
			t.Error("unsafe reassessment")
		}
	}
	spec.ReassessInvalidProposal = false
	if canReassess(&w, a) {
		t.Fatal("unexpected implicit retry")
	}
}

func TestPriorTrialFailureIsScoped(t *testing.T) {
	r := action.Record{Plan: action.Plan{Generation: 1, ActionName: "switch", TargetRef: "service://prod/api", IntentHash: "intent"}, State: action.StateRejected}
	r.ApprovalLog = []action.Approval{{Decision: "reject", IntentHash: "intent", ReviewDigest: "proof", Comment: "private", TrialFailure: &action.TrialFailure{Field: "path", Samples: 48, ControlFailures: 24, CandidateFailures: 24}}}
	prior := func() string { return priorMitigations(2, []action.Record{r}, []string{r.TargetRef}) }
	if got := prior(); !strings.Contains(got, "candidate_failures") || !strings.Contains(got, "path") || strings.Contains(got, "private") {
		t.Fatalf("feedback %s", got)
	}
	r.ApprovalLog[0].IntentHash = "other"
	if strings.Contains(prior(), "candidate_failures") {
		t.Fatal("foreign trial disclosed")
	}
}
