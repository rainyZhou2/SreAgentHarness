package workengine

import (
	"fmt"
	"time"

	"go-sre-harness/internal/orchestration"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/plugin"
	"go-sre-harness/internal/work"
)

func extensionCatalog(cfg Config, extensions []plugin.WorkExtension) (*orchestration.Catalog, map[work.EventGoalKey]work.EventGoal, error) {
	var templates []work.Template
	for _, x := range extensions {
		if tc, ok := x.(plugin.TemplateContributor); ok {
			templates = append(templates, tc.WorkTemplates()...)
		}
	}
	cat, err := orchestration.NewCatalog(append(templates, cfg.Templates...))
	if err != nil {
		return nil, nil, err
	}
	overrides := make(map[string]bool, len(cfg.Templates))
	for _, t := range cfg.Templates {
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
				goal.TargetSets = nil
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
	if err := cfg.ValidateEventGoals(); err != nil {
		return nil, nil, err
	}
	for _, goal := range cfg.EventGoals {
		key := goal.Key
		if _, ok := goals[key]; ok {
			return nil, nil, fmt.Errorf("event goal conflicts with extension for %+v", key)
		}
		tpl, ok := cat.Get(key.TemplateID)
		if !ok {
			return nil, nil, fmt.Errorf("event goal: unknown template %q", key.TemplateID)
		}
		n := work.NewWork{TenantID: key.TenantID, Template: tpl, Goal: work.GoalSpec{Intent: "investigate", SubjectRefs: []string{key.Subject}}}
		if err := n.BindEventGoal(goal); err != nil {
			return nil, nil, fmt.Errorf("event goal %+v: %w", key, err)
		}
		if err := n.Goal.Normalize(); err != nil {
			return nil, nil, fmt.Errorf("event goal %+v: %w", key, err)
		}
		if err := n.Template.ValidateGoal(n.Goal); err != nil {
			return nil, nil, fmt.Errorf("event goal %+v: %w", key, err)
		}
		goals[key] = goal
	}
	return cat, goals, nil
}

// ValidateEventGoals checks declarations without requiring installed extensions.
func (c Config) ValidateEventGoals() error {
	seen := make(map[work.EventGoalKey]bool, len(c.EventGoals))
	for i, g := range c.EventGoals {
		if seen[g.Key] {
			return fmt.Errorf("duplicate event goal for %+v", g.Key)
		}
		seen[g.Key] = true
		if err := g.ValidateScope(); err != nil {
			return fmt.Errorf("work.event_goals[%d]: %w", i, err)
		}
	}
	return nil
}

type metricQueryValidator interface {
	ValidateMetricQuery(target, query string, window time.Duration) error
}

func validateEventMetrics(goals []work.EventGoal, sources outcome.MetricSourceMap) error {
	for _, goal := range goals {
		for _, group := range [][]outcome.Objective{goal.Success.AllOf, goal.Success.AnyOf} {
			for _, obj := range group {
				if obj.Metric == nil || obj.Optional {
					continue
				}
				src := sources[obj.Metric.Source]
				if src == nil {
					return fmt.Errorf("work.event_goals: objective %s: %w %q", obj.ID, outcome.ErrUnknownSource, obj.Metric.Source)
				}
				if v, ok := src.(metricQueryValidator); ok {
					target := obj.TargetRef
					if target == "" {
						target = goal.Key.Subject
					}
					if err := v.ValidateMetricQuery(target, obj.Metric.Query, obj.Window.D()); err != nil {
						return fmt.Errorf("work.event_goals: objective %s: %w", obj.ID, err)
					}
				}
			}
		}
	}
	return nil
}
