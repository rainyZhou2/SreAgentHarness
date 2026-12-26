package sre

import (
	"slices"
	"testing"

	"go-sre-harness/internal/work"
)

func TestDependencyIncidentAndCorrection(t *testing.T) {
	for _, tpl := range []work.Template{DependencyIncidentTemplate(), CorrectionTemplate()} {
		if err := tpl.Normalize(); err != nil {
			t.Fatal(err)
		}
		if !tpl.RequireMachineSuccess || len(tpl.Stages) != 3 || tpl.Stages[2].Type != work.StageVerify || !slices.Contains(tpl.Stages[1].Action.Allowed, "config.transition") || tpl.Stages[1].Action.FromProposal != tpl.Stages[0].ID {
			t.Fatal("uncontrolled workflow")
		}
	}
	if slices.Contains(ServiceReleaseIncidentTemplate().Stages[1].Action.Allowed, "config.transition") {
		t.Fatal("old template authority changed")
	}
}
