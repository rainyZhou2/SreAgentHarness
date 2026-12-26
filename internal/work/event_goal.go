package work

import (
	"encoding/json"
	"slices"
	"strings"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/outcome"
)

type EventGoalKey struct {
	TenantID   string `json:"tenant_id,omitempty"`
	TemplateID string `json:"template_id"`
	Subject    string `json:"subject"`
}

type EventGoal struct {
	Key        EventGoalKey        `json:"key"`
	Success    outcome.Spec        `json:"success"`
	Shadow     *outcome.Spec       `json:"shadow,omitempty"`
	StageID    string              `json:"stage_id,omitempty"`
	Targets    map[string]string   `json:"targets,omitempty"`
	TargetSets map[string][]string `json:"target_sets,omitempty"`
	Subjects   []string            `json:"subjects,omitempty"`
}

type ActionTarget struct {
	Subject    string   `json:"subject"`
	Target     string   `json:"target,omitempty"`
	Candidates []string `json:"candidates,omitempty"`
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
	// Goal normalization sorts subjects, so the triggering service may no
	// longer be first after binding a deployment or another action target.
	for _, spec := range []*outcome.Spec{success, shadow} {
		if spec == nil {
			continue
		}
		for _, objs := range [][]outcome.Objective{spec.AllOf, spec.AnyOf} {
			for i := range objs {
				if objs[i].TargetRef == "" {
					objs[i].TargetRef = g.Key.Subject
				}
			}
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
	if len(g.TargetSets) > 0 {
		if err := g.ValidateScope(); err != nil {
			return err
		}
	}
	if len(g.Targets)+len(g.TargetSets) == 0 {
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
			binding := ActionTarget{Subject: g.Key.Subject}
			if ref, ok := g.Targets[name]; ok {
				target, err := cpkit.NormalizeRef(ref)
				if err != nil {
					return invalidf("target for %q: %v", name, err)
				}
				binding.Target = target
			} else if candidates, ok := g.TargetSets[name]; ok {
				binding.Candidates = slices.Clone(candidates)
				slices.Sort(binding.Candidates)
			} else {
				continue
			}
			allowed = append(allowed, name)
			a.TargetByAction[name] = binding
			for _, target := range binding.refs() {
				if !slices.Contains(n.Goal.SubjectRefs, target) {
					n.Goal.SubjectRefs = append(n.Goal.SubjectRefs, target)
					n.Subjects = append(n.Subjects, SubjectLink{Kind: "subject", ID: target})
				}
			}
		}
		if len(allowed) == 0 {
			return invalidf("stage %q allows no configured action", g.StageID)
		}
		if len(allowed) != len(g.Targets)+len(g.TargetSets) {
			return invalidf("stage %q has unknown target action", g.StageID)
		}
		a.Allowed = allowed
		n.Template, n.Goal.Success, n.Goal.Shadow = tpl, success, shadow
		return nil
	}
	return invalidf("no proposal stage %q", g.StageID)
}

func (b ActionTarget) refs() []string {
	if b.Target != "" {
		return []string{b.Target}
	}
	return b.Candidates
}

func (b ActionTarget) valid() bool {
	if (b.Target == "") == (len(b.Candidates) == 0) || len(b.Candidates) > MaxSubjects {
		return false
	}
	seen := map[string]bool{}
	for _, ref := range append([]string{b.Subject}, b.refs()...) {
		if n, err := cpkit.NormalizeRef(ref); err != nil || n != ref || strings.Contains(ref, "*") {
			return false
		}
	}
	for _, ref := range b.Candidates {
		if seen[ref] {
			return false
		}
		seen[ref] = true
	}
	return true
}

func (a ActionSpec) ProposalTarget(name, ref string, subjects []string) (string, bool) {
	if ref == "" || len(subjects) == 0 || !slices.Contains(a.Allowed, name) {
		return "", false
	}
	if len(a.TargetByAction) == 0 {
		return ref, true
	}
	b, ok := a.TargetByAction[name]
	if !ok || !slices.Contains(subjects, b.Subject) {
		return "", false
	}
	if len(b.Candidates) > 0 {
		if !b.valid() || !slices.Contains(b.Candidates, ref) || !slices.Contains(subjects, ref) {
			return "", false
		}
		return ref, true
	}
	if (ref != b.Subject && ref != b.Target) || !slices.Contains(subjects, b.Target) {
		return "", false
	}
	return b.Target, true
}

// ValidateScope restricts configured bindings to explicit resources. Plugin
// contributors may also provide derived targets such as ingress strata.
func (g EventGoal) ValidateScope() error {
	key := g.Key
	if key.TenantID == "" || strings.TrimSpace(key.TenantID) != key.TenantID || strings.Contains(key.TenantID, "*") || key.TemplateID == "" {
		return invalidf("event goal requires a tenant and template")
	}
	if (len(g.Targets)+len(g.TargetSets) > 0) != (g.StageID != "") {
		return invalidf("stage_id and targets must be provided together")
	}
	refs := append([]string{key.Subject}, g.Subjects...)
	for _, ref := range g.Targets {
		refs = append(refs, ref)
	}
	for name, candidates := range g.TargetSets {
		_, duplicate := g.Targets[name]
		b := ActionTarget{Subject: key.Subject, Candidates: candidates}
		if name == "" || duplicate || !b.valid() {
			return invalidf("invalid candidate targets for %q", name)
		}
		refs = append(refs, candidates...)
	}
	if len(refs) > MaxSubjects {
		return invalidf("too many event goal subjects")
	}
	for _, ref := range refs {
		if n, err := cpkit.NormalizeRef(ref); err != nil || n != ref || strings.Contains(ref, "*") {
			return invalidf("expected exact canonical subject %q", ref)
		}
	}
	for _, spec := range []*outcome.Spec{&g.Success, g.Shadow} {
		if spec == nil {
			continue
		}
		normalized, err := machineSuccess(spec)
		if err != nil {
			return err
		}
		for _, list := range [][]outcome.Objective{normalized.AllOf, normalized.AnyOf} {
			for _, obj := range list {
				if obj.TargetRef != "" && !slices.Contains(refs, obj.TargetRef) {
					return invalidf("objective %s outside configured subjects", obj.ID)
				}
			}
		}
	}
	return nil
}
