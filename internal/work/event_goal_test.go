package work

import (
	"slices"
	"testing"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/outcome"
)

func TestBoundActionsStayInsideWork(t *testing.T) {
	const service, pool = "service://prod/model", "deployment://prod/prefill"
	tpl := Template{ID: "latency", Stages: []Stage{{ID: "mitigate", Type: StageAction, Action: &ActionSpec{FromProposal: "investigate", Allowed: []string{"generic", "scale"}}}}}
	binding := EventGoal{Key: EventGoalKey{TenantID: "tenant", TemplateID: tpl.ID, Subject: service}, StageID: "mitigate", Targets: map[string]string{"scale": pool},
		Success: outcome.Spec{AllOf: []outcome.Objective{{ID: "ttft", Window: cpkit.Duration(time.Minute), TargetRef: service, Kind: outcome.KindMetric, Metric: &outcome.MetricExpr{Source: "prom", Query: "ttft", Operator: "<", Threshold: 1, Aggregate: outcome.AggMax}}}}}
	n := NewWork{TenantID: "tenant", Template: tpl, Goal: GoalSpec{SubjectRefs: []string{service}}}
	if err := n.BindEventGoal(binding); err != nil {
		t.Fatal(err)
	}
	a := n.Template.Stages[0].Action
	if len(tpl.Stages[0].Action.Allowed) != 2 || !slices.Equal(a.Allowed, []string{"scale"}) {
		t.Fatal("template was mutated or not scoped")
	}
	for _, ref := range []string{service, pool} {
		if target, ok := a.ProposalTarget("scale", ref, n.Goal.SubjectRefs); !ok || target != pool {
			t.Errorf("%q resolved to %q", ref, target)
		}
	}
	for _, tc := range []struct {
		name, ref string
		scope     []string
	}{
		{"scale", "deployment://prod/decode", n.Goal.SubjectRefs},
		{"generic", pool, n.Goal.SubjectRefs},
		{"scale", service, []string{service}},
		{"scale", pool, []string{pool}},
	} {
		if _, ok := a.ProposalTarget(tc.name, tc.ref, tc.scope); ok {
			t.Errorf("allowed %+v", tc)
		}
	}
}

func TestEventObjectivesDefaultToTriggeringServiceAfterSubjectSort(t *testing.T) {
	const service = "service://shop/cart"
	success := outcome.Spec{AllOf: []outcome.Objective{{ID: "ready", Kind: outcome.KindState, State: &outcome.StateExpr{Predicate: "ready", Equals: "yes"}}}}
	n := NewWork{TenantID: "shop", Template: Template{ID: "incident"}, Goal: GoalSpec{Intent: "restore", SubjectRefs: []string{service}}}
	goal := EventGoal{Key: EventGoalKey{TenantID: "shop", TemplateID: "incident", Subject: service}, Subjects: []string{"deployment://shop/cart"}, Success: success, Shadow: &success}
	if err := n.BindEventGoal(goal); err != nil {
		t.Fatal(err)
	}
	if err := n.Goal.Normalize(); err != nil {
		t.Fatal(err)
	}
	for _, spec := range []*outcome.Spec{n.Goal.Success, n.Goal.Shadow} {
		if spec.AllOf[0].TargetRef != service {
			t.Errorf("objective followed sorted primary %q instead of %q", n.Goal.PrimarySubject(), service)
		}
	}
	if success.AllOf[0].TargetRef != "" {
		t.Fatal("mutated shared objective")
	}
}
