package work

import (
	"encoding/json"
	"testing"

	"go-sre-harness/internal/outcome"
)

func TestEventGoalRequiresExplicitCandidate(t *testing.T) {
	const svc, a, b, c = "service://prod/api", "deployment://prod/api", "deployment://prod/auth", "deployment://prod/db"
	goal := EventGoal{Key: EventGoalKey{TenantID: "t", TemplateID: "test", Subject: svc}, StageID: "act", Targets: map[string]string{"scale": c}, Success: outcome.Spec{AllOf: []outcome.Objective{{ID: "ready", Kind: outcome.KindState, State: &outcome.StateExpr{Predicate: "ready", Equals: "yes"}}}}}
	if err := json.Unmarshal([]byte(`{"target_sets":{"rollback":["deployment://prod/api","deployment://prod/auth"]}}`), &goal); err != nil {
		t.Fatal(err)
	}
	n := NewWork{TenantID: "t", Goal: GoalSpec{SubjectRefs: []string{svc}}, Template: Template{ID: "test", Stages: []Stage{{ID: "act", Type: StageAction, Action: &ActionSpec{FromProposal: "investigate", Allowed: []string{"rollback", "scale"}}}}}}
	if err := goal.ValidateScope(); err != nil {
		t.Fatal(err)
	}
	if err := n.BindEventGoal(goal); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(n.Template)
	if err != nil {
		t.Fatal(err)
	}
	var frozen Template
	if err = json.Unmarshal(raw, &frozen); err != nil {
		t.Fatal(err)
	}
	act := frozen.Stages[0].Action
	for _, tc := range []struct{ name, ref, want string }{
		{"rollback", a, a}, {"rollback", b, b}, {"rollback", svc, ""}, {"rollback", c, ""}, {"scale", a, ""}, {"scale", svc, c}, {"unknown", a, ""},
	} {
		got, ok := act.ProposalTarget(tc.name, tc.ref, n.Goal.SubjectRefs)
		if got != tc.want || ok != (tc.want != "") {
			t.Errorf("%s %s: got %q %t", tc.name, tc.ref, got, ok)
		}
	}
	if _, ok := act.ProposalTarget("rollback", a, []string{svc, b}); ok {
		t.Error("escaped work subjects")
	}
	for _, invalid := range []string{`{"rollback":[]}`, `{"scale":["deployment://prod/api"]}`, `{"rollback":["deployment://prod/*"]}`, `{"rollback":["deployment://prod/api","deployment://prod/api"]}`} {
		bad := goal
		if err := json.Unmarshal([]byte(`{"target_sets":`+invalid+`}`), &bad); err != nil {
			t.Fatal(err)
		}
		if bad.ValidateScope() == nil {
			t.Errorf("accepted %s", invalid)
		}
	}
}
