package incident

import (
	"strings"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/incident/duty"
	"go-sre-harness/internal/work"
)

// Handoff describes outstanding checks, never permission to perform a change.
type Handoff struct {
	Checks     []string        `json:"checks"`
	Actions    []PendingAction `json:"actions,omitempty"`
	FollowUps  []FollowUp      `json:"follow_ups,omitempty"`
	Incomplete bool            `json:"incomplete,omitempty"`
}

type PendingAction struct {
	WorkID   string       `json:"work_id"`
	ActionID string       `json:"action_id"`
	Name     string       `json:"name"`
	State    action.State `json:"state"`
	Check    string       `json:"check"`
}

type FollowUp struct {
	Version         int64       `json:"version"`
	Generation      int         `json:"generation"`
	HighRisk        bool        `json:"high_risk,omitempty"`
	NeedsAssignment bool        `json:"needs_assignment,omitempty"`
	NeedsGoal       bool        `json:"needs_goal,omitempty"`
	WorkID          string      `json:"work_id"`
	Title           string      `json:"title"`
	Status          work.Status `json:"status"`
	Owner           string      `json:"owner,omitempty"`
	Due             *time.Time  `json:"due,omitempty"`
	Overdue         bool        `json:"overdue,omitempty"`
}

func actionCheck(a action.Record, current bool) string {
	switch a.State {
	case action.StateEffectUnknown, action.StateManualRecovery:
		return "RECONCILE_EFFECT"
	case action.StateDegraded, action.StateCompensationPending:
		return "REVIEW_COMPENSATION"
	case action.StateDispatched, action.StateApplied, action.StateVerifying:
		if a.ExternalWait != nil && a.State == action.StateDispatched {
			return "CHECK_EXTERNAL_APPROVAL"
		}
		return "VERIFY_CHANGE"
	case action.StateWaitingApproval:
		if current {
			return "REVIEW_APPROVAL"
		}
	}
	return ""
}

func handoff(root work.Work, view Projection, children []work.Work, actions []action.Record, related []work.Work, truncated bool) Handoff {
	out := Handoff{Checks: []string{}, Incomplete: truncated || view.SecondaryIncidentsTruncated}
	current := map[string]int{}
	if !root.Status.Terminal() {
		current[root.ID] = root.Generation
	}
	for _, child := range children {
		if !child.Status.Terminal() {
			current[child.ID] = child.Generation
		}
	}
	checks := map[string]bool{}
	for _, a := range actions {
		gen, active := current[a.WorkID]
		check := actionCheck(a, active && gen == a.Generation)
		if check == "" {
			continue
		}
		checks[check] = true
		out.Actions = append(out.Actions, PendingAction{WorkID: a.WorkID, ActionID: a.ID, Name: a.ActionName, State: a.State, Check: check})
	}
	for _, secondary := range view.SecondaryIncidents {
		if !secondary.Status.Terminal() {
			checks["CHECK_SECONDARY_INCIDENT"] = true
		}
	}
	switch {
	case !root.MachineSuccess():
		checks["DEFINE_RECOVERY_GOAL"] = true
	case view.Recovery.Status == RecoveryInsufficient:
		checks["RESTORE_TELEMETRY"] = true
	case view.Recovery.Status != RecoveryRecovered:
		checks["VERIFY_RECOVERY"] = true
	}
	if !view.RCA.RootCauseKnown {
		checks["REVIEW_RCA"] = true
	}
	if root.Status.Terminal() {
		switch view.Postmortem.Status {
		case PostmortemNotStarted:
			checks["START_POSTMORTEM"] = true
		case PostmortemReviewRequired:
			checks["REVIEW_POSTMORTEM"] = true
		case PostmortemDrafting:
			if view.Postmortem.WorkStatus.Terminal() {
				checks["REVIEW_POSTMORTEM"] = true
			}
		}
	}
	for _, w := range related {
		if w.TenantID != root.TenantID || w.Goal.Labels["source_work"] != root.ID || !w.IsImprovement() || w.ParentID != "" || accepted(w) {
			continue
		}
		f := FollowUp{Version: w.Version, Generation: w.Generation, HighRisk: w.HighRiskImprovement(), NeedsGoal: w.HighRiskImprovement() && !w.MachineSuccess(), NeedsAssignment: w.NeedsAssignment(view.ProjectedAt) || w.Status.Terminal(), WorkID: w.ID, Title: w.Title, Status: w.Status, Owner: strings.TrimSpace(w.Goal.Labels["owner"]), Due: w.Goal.Deadline}
		if w.Status.Terminal() {
			checks["REVIEW_FAILED_FOLLOW_UP"] = true
		} else {
			f.Overdue = w.ImprovementOverdue(view.ProjectedAt)
			if f.Overdue {
				checks["OVERDUE_FOLLOW_UP"] = true
			}
			if f.NeedsAssignment {
				checks["ASSIGN_FOLLOW_UP"] = true
			}
		}
		out.FollowUps = append(out.FollowUps, f)
	}
	// A possibly dispatched action takes precedence even after cancellation or reopen.
	checks["READ_FULL_HISTORY"] = out.Incomplete
	for _, check := range []string{"RECONCILE_EFFECT", "REVIEW_COMPENSATION", "CHECK_SECONDARY_INCIDENT", "READ_FULL_HISTORY",
		"CHECK_EXTERNAL_APPROVAL", "VERIFY_CHANGE", "REVIEW_APPROVAL", "RESTORE_TELEMETRY", "DEFINE_RECOVERY_GOAL",
		"VERIFY_RECOVERY", "REVIEW_RCA", "START_POSTMORTEM", "REVIEW_POSTMORTEM", "REVIEW_FAILED_FOLLOW_UP", "OVERDUE_FOLLOW_UP", "ASSIGN_FOLLOW_UP"} {
		if checks[check] {
			out.Checks = append(out.Checks, check)
		}
	}
	return out
}

// AttachDuty adds coordination data read at the same version as the Work.
func (p *Projection) AttachDuty(s *duty.State) {
	if s == nil || s.Generation != p.Generation {
		return
	}
	p.Duty = s
	times := p.Recovery.Timing(*s)
	p.SymptomSeconds = &times
	if s.Notice != nil && s.Notice.Status == "unknown" {
		p.Handoff.Checks = append(p.Handoff.Checks, "RECONCILE_NOTICE")
	}
}
