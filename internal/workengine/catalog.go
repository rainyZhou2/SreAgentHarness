package workengine

import (
	"fmt"

	"go-sre-harness/internal/orchestration"
	"go-sre-harness/internal/plugin"
	"go-sre-harness/internal/work"
)

func extensionCatalog(operator []work.Template, extensions []plugin.WorkExtension) (*orchestration.Catalog, map[work.EventGoalKey]work.EventGoal, error) {
	var templates []work.Template
	for _, x := range extensions {
		if tc, ok := x.(plugin.TemplateContributor); ok {
			templates = append(templates, tc.WorkTemplates()...)
		}
	}
	cat, err := orchestration.NewCatalog(append(templates, operator...))
	if err != nil {
		return nil, nil, err
	}
	overrides := make(map[string]bool, len(operator))
	for _, t := range operator {
		overrides[t.ID] = true
	}
	goals := make(map[work.EventGoalKey]work.EventGoal)
	for _, x := range extensions {
		gc, ok := x.(plugin.EventGoalContributor)
		if !ok {
			continue
		}
		for _, goal := range gc.EventGoals() {
			key := goal.Key
			tpl, ok := cat.Get(key.TemplateID)
			if !ok || key.TenantID == "" || key.Subject == "" {
				return nil, nil, fmt.Errorf("invalid event goal key %+v", key)
			}
			if overrides[key.TemplateID] {
				if !tpl.RequireMachineSuccess {
					continue
				}
				goal.Targets = nil
			}
			if _, exists := goals[key]; exists {
				return nil, nil, fmt.Errorf("duplicate event goal for %+v", key)
			}
			n := work.NewWork{TenantID: key.TenantID, Template: tpl, Goal: work.GoalSpec{SubjectRefs: []string{key.Subject}}}
			if err := n.BindEventGoal(goal); err != nil {
				return nil, nil, fmt.Errorf("event goal %+v: %w", key, err)
			}
			goals[key] = goal
		}
	}
	return cat, goals, nil
}
