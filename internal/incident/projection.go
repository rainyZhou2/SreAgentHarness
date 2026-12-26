// Package incident projects SRE-specific state from the existing Work ledger.
package incident

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/evidenceplan"
	"go-sre-harness/internal/incident/duty"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/work"
)

// Store is the read-only ledger needed by the projector.
type Store interface {
	LatestEvidencePlan(context.Context, string, string) (*evidenceplan.RecordedPlan, error)
	ListActions(context.Context, string, string) ([]action.Record, error)
	ListChildActions(context.Context, string, string) ([]action.Record, error)
	Children(ctx context.Context, tenantID, parentID string) ([]work.Work, error)
	ListOutcomes(ctx context.Context, tenantID, workID string, limit int) ([]outcome.Evaluation, error)
	InvestigationLedger
	PostmortemsFor(ctx context.Context, tenantID, sourceWorkID string) ([]work.Work, error)
	ListSubjects(ctx context.Context, tenantID, workID string) ([]work.SubjectLink, error)
	SecondaryIncidentsFor(ctx context.Context, tenantID, sourceWorkID string) ([]work.SecondaryIncident, error)
}

// ChildView summarizes one direct child without creating another lifecycle.
type ChildView struct {
	WorkID     string        `json:"work_id"`
	Role       string        `json:"role"`
	Status     work.Status   `json:"status"`
	Generation int           `json:"generation"`
	Outcome    *OutcomeRef   `json:"outcome,omitempty"`
	Decisions  []DecisionRef `json:"decisions,omitempty"`
}

// Projection contains independent Incident dimensions at one read time.
type Projection struct {
	Duty                        *duty.State             `json:"duty,omitempty"`
	SymptomSeconds              *duty.Timing            `json:"symptom_seconds,omitempty"`
	Handoff                     Handoff                 `json:"handoff"`
	WorkID                      string                  `json:"work_id"`
	Generation                  int                     `json:"generation"`
	Recovery                    RecoveryView            `json:"recovery"`
	RCA                         RCAView                 `json:"rca"`
	Remediation                 Remediation             `json:"remediation"`
	Postmortem                  PostmortemView          `json:"postmortem"`
	CausedBy                    *CauseView              `json:"caused_by,omitempty"`
	SecondaryIncidents          []SecondaryIncidentView `json:"secondary_incidents"`
	SecondaryIncidentsTruncated bool                    `json:"secondary_incidents_truncated"`
	Children                    []ChildView             `json:"children"`
	ProjectedAt                 time.Time               `json:"projected_at"`
}

var ErrScope = errors.New("resource outside the incident scope")

// Snapshot contains the same root rows used by the generic Work view.
type Snapshot struct {
	Children []work.Work
	Outcomes []outcome.Evaluation
	Actions  []action.Record
}

func Read(ctx context.Context, store Store, w work.Work) (Snapshot, error) {
	var in Snapshot
	var err error
	if in.Children, err = store.Children(ctx, w.TenantID, w.ID); err != nil {
		return Snapshot{}, err
	}
	if in.Outcomes, err = store.ListOutcomes(ctx, w.TenantID, w.ID, 50); err != nil {
		return Snapshot{}, err
	}
	if in.Actions, err = store.ListActions(ctx, w.TenantID, w.ID); err != nil {
		return Snapshot{}, err
	}
	return in, nil
}

func Project(ctx context.Context, store Store, incident work.Work, now time.Time) (Projection, error) {
	in, err := Read(ctx, store, incident)
	if err != nil {
		return Projection{}, err
	}
	return in.Project(ctx, store, incident, now, func(string) bool { return true })
}

// CurrentChildren keeps observations from earlier parent generations out of
// today's conclusion. Unsettled side effects still need reconciliation.
func CurrentChildren(parent work.Work, children []work.Work) []work.Work {
	var current []work.Work
	for _, child := range children {
		gen := child.Goal.Labels["parent_generation"]
		if child.TenantID == parent.TenantID && child.ParentID == parent.ID && (gen == strconv.Itoa(parent.Generation) || gen == "" && parent.Generation == 1) {
			current = append(current, child)
		}
	}
	return current
}

func (in Snapshot) Project(ctx context.Context, store Store, incident work.Work, now time.Time, allowed func(string) bool) (Projection, error) {
	if incident.Kind != work.KindIncident || now.IsZero() {
		return Projection{}, fmt.Errorf("%w: incident and projection time are required", work.ErrInvalid)
	}
	out := Projection{WorkID: incident.ID, Generation: incident.Generation, Children: []ChildView{},
		SecondaryIncidents: []SecondaryIncidentView{}, ProjectedAt: now.UTC()}
	children := CurrentChildren(incident, in.Children)
	for _, child := range children {
		role := child.Goal.Labels["child_key"]
		if role != "mitigation" && role != "rca" {
			continue
		}
		view := ChildView{WorkID: child.ID, Role: role, Status: child.Status, Generation: child.Generation}
		evals, err := store.ListOutcomes(ctx, child.TenantID, child.ID, 50)
		if err != nil {
			return Projection{}, fmt.Errorf("child %s outcomes: %w", child.ID, err)
		}
		if ev, ok := latestOutcome(evals, child); ok {
			ref := outcomeReference(ev)
			view.Outcome = &ref
		}
		out.Children = append(out.Children, view)
	}
	sort.Slice(out.Children, func(i, j int) bool {
		if out.Children[i].Role == out.Children[j].Role {
			return out.Children[i].WorkID < out.Children[j].WorkID
		}
		return out.Children[i].Role < out.Children[j].Role
	})
	out.Recovery = projectRecovery(incident, children, in.Outcomes, out.Children)
	investigation, err := Investigate(ctx, store, incident, in.Children, now.UTC())
	if err != nil {
		return Projection{}, err
	}
	if err := investigation.attachPlans(ctx, store, incident, children, now); err != nil {
		return Projection{}, fmt.Errorf("incident evidence plans: %w", err)
	}
	out.RCA = investigation.RCA
	postmortems, err := store.PostmortemsFor(ctx, incident.TenantID, incident.ID)
	if err != nil {
		return Projection{}, fmt.Errorf("incident %s postmortems: %w", incident.ID, err)
	}
	out.Postmortem, out.Remediation, err = Progress(incident, postmortems, now)
	if err != nil {
		return Projection{}, err
	}
	out.CausedBy, out.SecondaryIncidents, out.SecondaryIncidentsTruncated, err = projectCausation(ctx, store, incident, allowed)
	if err != nil {
		return Projection{}, err
	}
	for i := range out.Children {
		if out.Children[i].Role == "rca" {
			out.Children[i].Decisions = decisionsForWork(out.RCA.Decisions, out.Children[i].WorkID)
		}
	}
	actions := in.Actions
	truncated := len(actions) >= 500
	if len(in.Children) > 0 {
		childActions, err := store.ListChildActions(ctx, incident.TenantID, incident.ID)
		if err != nil {
			return Projection{}, fmt.Errorf("incident child actions: %w", err)
		}
		truncated = truncated || len(childActions) >= 500
		actions = append(slices.Clone(actions), childActions...)
	}
	for _, x := range actions {
		if !allowed(x.TargetRef) {
			return Projection{}, ErrScope
		}
	}
	for _, related := range postmortems {
		for _, ref := range related.Goal.SubjectRefs {
			if !allowed(ref) {
				return Projection{}, ErrScope
			}
		}
	}
	out.Handoff = handoff(incident, out, children, actions, postmortems, truncated)
	return out, nil
}

func decisionsForWork(decisions []DecisionRef, workID string) []DecisionRef {
	var out []DecisionRef
	for _, d := range decisions {
		if d.WorkID == workID {
			out = append(out, d)
		}
	}
	return out
}
