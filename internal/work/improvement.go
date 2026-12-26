package work

import (
	"maps"
	"slices"
	"strings"
	"time"

	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/outcome"
)

type Assignment struct {
	Generation int           `json:"generation"`
	Owner      string        `json:"owner"`
	Due        time.Time     `json:"due"`
	Success    *outcome.Spec `json:"success,omitempty"`
}

func (w Work) IsImprovement() bool {
	return w.Goal.Labels["improvement"] == "true" && w.Goal.Labels["source_work"] != ""
}

func (w Work) HighRiskImprovement() bool {
	risk := domain.RiskClass(w.Goal.Labels["risk"])
	return w.IsImprovement() && (strings.EqualFold(w.Goal.Labels["priority"], "high") || risk == domain.RiskR2 || risk == domain.RiskR3)
}

func (w Work) ImprovementOverdue(now time.Time) bool {
	return w.IsImprovement() && !w.Status.Terminal() && w.Goal.Deadline != nil && !now.Before(*w.Goal.Deadline)
}

func (w Work) NeedsAssignment(now time.Time) bool {
	return w.IsImprovement() && !w.Status.Terminal() && (strings.TrimSpace(w.Goal.Labels["owner"]) == "" || w.Goal.Deadline == nil || w.ImprovementOverdue(now) || w.HighRiskImprovement() && !w.MachineSuccess())
}

// ValidateImprovement binds acceptance to the original incident's resource scope.
func (g GoalSpec) ValidateImprovement() error {
	w := Work{Goal: g}
	if !w.IsImprovement() {
		return invalidf("missing improvement source")
	}
	switch domain.RiskClass(g.Labels["risk"]) {
	case "", domain.RiskR0, domain.RiskR1, domain.RiskR2, domain.RiskR3:
	default:
		return invalidf("invalid improvement risk")
	}
	switch g.Labels["priority"] {
	case "low", "medium", "high":
	default:
		return invalidf("invalid improvement priority")
	}
	owner := g.Labels["owner"]
	if len(owner) > 128 || strings.ContainsAny(owner, "\r\n\x00") {
		return invalidf("invalid improvement owner")
	}
	if w.HighRiskImprovement() {
		if strings.TrimSpace(owner) == "" || g.Deadline == nil {
			return invalidf("high risk improvements require owner, due and machine success")
		}
		if _, err := machineSuccess(g.Success); err != nil {
			return err
		}
	}
	if g.Success != nil {
		for _, list := range [][]outcome.Objective{g.Success.AllOf, g.Success.AnyOf} {
			for _, obj := range list {
				if obj.TargetRef == "" && len(g.SubjectRefs) == 0 && obj.Kind != outcome.KindHuman {
					return invalidf("improvement objective requires a source subject")
				}
				if obj.TargetRef != "" && !slices.Contains(g.SubjectRefs, obj.TargetRef) {
					return invalidf("improvement objective outside source scope")
				}
			}
		}
	}
	return nil
}

func (w Work) Reassign(a *Assignment, now time.Time) (GoalSpec, error) {
	if !w.IsImprovement() || a == nil || a.Generation != w.Generation || !a.Due.After(now) || strings.TrimSpace(a.Owner) == "" {
		return GoalSpec{}, invalidf("assignment requires the current generation, owner and future due date")
	}
	owner := strings.TrimSpace(a.Owner)
	if (w.Status.Terminal() || w.ImprovementOverdue(now)) && strings.EqualFold(owner, strings.TrimSpace(w.Goal.Labels["owner"])) {
		return GoalSpec{}, invalidf("overdue or reopened improvements require a different owner")
	}
	goal := w.Goal
	goal.Labels = maps.Clone(goal.Labels)
	goal.Labels["owner"] = owner
	due := a.Due.UTC()
	goal.Deadline = &due
	if a.Success != nil {
		if w.MachineSuccess() {
			return GoalSpec{}, invalidf("cannot replace machine acceptance during assignment")
		}
		goal.Success = a.Success
	}
	if err := goal.Normalize(); err != nil {
		return GoalSpec{}, err
	}
	return goal, goal.ValidateImprovement()
}

const (
	ImprovementReviewReason     = "improvement_review_required"
	ImprovementOverdueReason    = "improvement_reassignment_required"
	ImprovementUnassignedReason = "improvement_assignment_required"
)

// HoldImprovement fences a missed deadline without restarting a ticket or
// implicitly resuming a suspended Work. The caller must compare the version.
func (w Work) HoldImprovement(now time.Time) Mutation {
	reason, event := ImprovementUnassignedReason, "improvement.unassigned"
	if w.ImprovementOverdue(now) {
		reason, event = ImprovementOverdueReason, "improvement.overdue"
	}
	m := Mutation{TenantID: w.TenantID, WorkID: w.ID, ActorType: "system", ActorID: "improvement", ExpectedVersion: w.Version, Now: now, ClearWake: true}
	if w.Status == StatusBlocked && w.Reason != ImprovementOverdueReason && w.Reason != ImprovementUnassignedReason {
		reason = ImprovementReviewReason
	}
	if w.Reason == reason && reason != ImprovementReviewReason {
		return m
	}
	m.Reason = &reason
	if w.Status != StatusNew && w.Status != StatusSuspended && w.Status != StatusBlocked {
		blocked := StatusBlocked
		m.Status = &blocked
	}
	m.Events = []NewEvent{{Type: event, Payload: map[string]any{"owner": w.Goal.Labels["owner"], "due": w.Goal.Deadline, "generation": w.Generation}}}
	return m
}

// CheckImprovementMutation rechecks time-sensitive assignment rules after
// the version check and row lock, including a deadline crossed while waiting.
func (w Work) CheckImprovementMutation(m Mutation, now time.Time) error {
	if !w.IsImprovement() {
		return nil
	}
	if m.Status != nil && *m.Status == StatusSucceeded && w.NeedsAssignment(now) {
		return invalidf("improvement requires assignment")
	}
	if m.Goal == nil {
		return nil
	}
	if m.Command == nil || (m.Command.Type != CmdReassign && m.Command.Type != CmdReopen) {
		return invalidf("improvement goal requires assignment")
	}
	if err := m.Goal.ValidateImprovement(); err != nil {
		return err
	}
	if (w.ImprovementOverdue(now) || w.Status.Terminal()) && strings.EqualFold(strings.TrimSpace(w.Goal.Labels["owner"]), m.Goal.Labels["owner"]) {
		return invalidf("assignment must change the owner")
	}
	if m.Goal.Deadline == nil || !m.Goal.Deadline.After(now) {
		return invalidf("assignment requires a future deadline")
	}
	return nil
}
