package work

import (
	"encoding/json"
	"slices"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/outcome"
)

type EventGoalKey struct {
	TenantID   string `json:"tenant_id,omitempty"`
	TemplateID string `json:"template_id"`
	Subject    string `json:"subject"`
}

type EventGoal struct {
	Key      EventGoalKey      `json:"key"`
	Success  outcome.Spec      `json:"success"`
	Shadow   *outcome.Spec     `json:"shadow,omitempty"`
	StageID  string            `json:"stage_id,omitempty"`
	Targets  map[string]string `json:"targets,omitempty"`
	Subjects []string          `json:"subjects,omitempty"`
}

type ActionTarget struct {
	Subject string `json:"subject"`
	Target  string `json:"target"`
}

func (n *NewWork) BindEventGoal(g EventGoal) error {
	if n.TenantID != g.Key.TenantID || n.Template.ID != g.Key.TemplateID || !slices.Contains(n.Goal.SubjectRefs, g.Key.Subject) {
		return invalidf("event goal does not match tenant, template and subject")
	}
	success, err := machineSuccess(&g.Success)
	if err != nil {
		return err
	}
	var shadow *outcome.Spec
	if g.Shadow != nil {
		shadow, err = machineSuccess(g.Shadow)
		if err != nil {
			return err
		}
	}
	raw, err := json.Marshal(n.Template)
	if err != nil {
		return err
	}
	var tpl Template
	if err := json.Unmarshal(raw, &tpl); err != nil {
		return err
	}
	for _, rawSubject := range g.Subjects {
		target, err := cpkit.NormalizeRef(rawSubject)
		if err != nil {
			return invalidf("subject %q: %v", rawSubject, err)
		}
		if !slices.Contains(n.Goal.SubjectRefs, target) {
			n.Goal.SubjectRefs = append(n.Goal.SubjectRefs, target)
			n.Subjects = append(n.Subjects, SubjectLink{Kind: "subject", ID: target})
		}
	}
	if len(g.Targets) == 0 {
		n.Template, n.Goal.Success, n.Goal.Shadow = tpl, success, shadow
		return nil
	}
	for _, stage := range tpl.Stages {
		if stage.ID != g.StageID {
			continue
		}
		a := stage.Action
		if a == nil || a.FromProposal == "" || a.Target != "" || len(a.TargetByAction) != 0 {
			return invalidf("stage %q cannot bind proposal targets", g.StageID)
		}
		a.TargetByAction = make(map[string]ActionTarget)
		var allowed []string
		for _, name := range a.Allowed {
			ref, ok := g.Targets[name]
			if !ok {
				continue
			}
			target, err := cpkit.NormalizeRef(ref)
			if err != nil {
				return invalidf("target for %q: %v", name, err)
			}
			allowed = append(allowed, name)
			a.TargetByAction[name] = ActionTarget{Subject: g.Key.Subject, Target: target}
			if !slices.Contains(n.Goal.SubjectRefs, target) {
				n.Goal.SubjectRefs = append(n.Goal.SubjectRefs, target)
				n.Subjects = append(n.Subjects, SubjectLink{Kind: "subject", ID: target})
			}
		}
		if len(allowed) == 0 {
			return invalidf("stage %q allows no configured action", g.StageID)
		}
		a.Allowed = allowed
		n.Template, n.Goal.Success, n.Goal.Shadow = tpl, success, shadow
		return nil
	}
	return invalidf("no proposal stage %q", g.StageID)
}

func (a ActionSpec) ProposalTarget(name, ref string, subjects []string) (string, bool) {
	if ref == "" || len(subjects) == 0 || !slices.Contains(a.Allowed, name) {
		return "", false
	}
	if len(a.TargetByAction) == 0 {
		return ref, true
	}
	b, ok := a.TargetByAction[name]
	if !ok || (ref != b.Subject && ref != b.Target) || !slices.Contains(subjects, b.Subject) || !slices.Contains(subjects, b.Target) {
		return "", false
	}
	return b.Target, true
}
