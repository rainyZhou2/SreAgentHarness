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
