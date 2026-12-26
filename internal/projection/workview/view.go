// Package workview assembles a read-only view of one Work and its incident ledger.
package workview

import (
	"context"
	"strings"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/incident"
	"go-sre-harness/internal/incident/duty"
	"go-sre-harness/internal/protocol"
	"go-sre-harness/internal/work"
)

// Ledger is read from a single database snapshot.
type Ledger interface {
	incident.Store
	IncidentDuty(context.Context, string, string) (*duty.State, error)
	GoalSubjectRefs(context.Context, string, string) ([]string, error)
	GetWork(context.Context, string, string) (work.Work, error)
	UnmetDependencies(context.Context, string, string) ([]string, error)
	ListRunLinks(context.Context, string, string) ([]work.RunLink, error)
}

func Project(ctx context.Context, ledger Ledger, tenant, id string, now time.Time, allowed func(string) bool) (protocol.View, error) {
	wk, err := ledger.GetWork(ctx, tenant, id)
	if err != nil {
		return protocol.View{}, err
	}
	if allowed == nil {
		return protocol.View{}, incident.ErrScope
	}
	for _, ref := range wk.Goal.SubjectRefs {
		if !allowed(ref) {
			return protocol.View{}, incident.ErrScope
		}
	}
	unmet, err := ledger.UnmetDependencies(ctx, tenant, wk.ID)
	if err != nil {
		return protocol.View{}, err
	}
	v := protocol.View{SchemaVersion: protocol.SchemaVersion, ContractVersion: protocol.ContractVersion, MinimumReaderVersion: protocol.MinimumReaderVersion, Work: wk, WaitingOn: work.WaitingOn(wk, len(unmet) > 0 && wk.Status == work.StatusNew),
		Controls: protocol.Controls(wk.Status), LastSeq: wk.LastSeq}
	for i, st := range wk.Template.Stages {
		status := "pending"
		switch {
		case i < wk.Stage || wk.Status == work.StatusSucceeded:
			status = "done"
		case i == wk.Stage && !wk.Status.Terminal():
			status = "current"
		}
		v.Stages = append(v.Stages, protocol.StageView{ID: st.ID, Type: string(st.Type), Phase: st.Phase, Status: status})
	}
	if v.Runs, err = ledger.ListRunLinks(ctx, tenant, wk.ID); err != nil {
		return protocol.View{}, err
	}
	in, err := incident.Read(ctx, ledger, wk)
	if err != nil {
		return protocol.View{}, err
	}
	dispatched := false
	for _, x := range in.Actions {
		if !allowed(x.TargetRef) {
			return protocol.View{}, incident.ErrScope
		}
		v.Actions = append(v.Actions, protocol.ActionView{ID: x.ID, Name: x.ActionName, Target: x.TargetRef, State: string(x.State),
			Risk: string(x.Risk), MayHaveDispatched: x.MayHaveDispatched, DispatchClass: x.DispatchClass,
			NeedsHuman: x.State == action.StateWaitingApproval || x.State == action.StateEffectUnknown || x.State == action.StateManualRecovery})
		dispatched = dispatched || x.MayHaveDispatched
	}
	if dispatched {
		v.CancelNote = "Cancelling stops further scheduling. Actions already dispatched are not undone; their effects stay tracked until they are verified or resolved by a human."
	}
	outs := wk.CurrentOutcomes(in.Outcomes)
	if len(outs) > 0 {
		v.Outcome = &protocol.OutcomeView{Verdict: string(outs[0].Verdict), EvaluatedAt: outs[0].EvaluatedAt, Reasons: outs[0].Reasons,
			EvidenceID: outs[0].ID}
	}
	for _, k := range in.Children {
		for _, ref := range k.Goal.SubjectRefs {
			if !allowed(ref) {
				return protocol.View{}, incident.ErrScope
			}
		}
		n := work.GraphNode{ID: k.ID, ParentID: wk.ID, Depth: k.Depth, Kind: k.Kind, Status: k.Status, Title: k.Title, Queue: k.Queue,
			Reason: k.Reason}
		n.WaitingOn = work.WaitingOn(k, strings.HasPrefix(k.Reason, "held"))
		v.Children = append(v.Children, n)
	}
	if wk.Kind == work.KindIncident {
		projection, err := in.Project(ctx, ledger, wk, now, allowed)
		if err != nil {
			return protocol.View{}, err
		}
		if wk.ParentID == "" {
			state, err := ledger.IncidentDuty(ctx, tenant, id)
			if err != nil {
				return protocol.View{}, err
			}
			if state != nil && state.Generation == wk.Generation {
				projection.Duty = state
				times := projection.Recovery.Timing(*state)
				projection.SymptomSeconds = &times
			}
		}
		v.Incident = &projection
	}

	return v, nil
}
