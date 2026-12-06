package action

import (
	"context"
	"fmt"
	"time"
)

func (rt *Runtime) ProposeCompensation(ctx context.Context, tenantID, actionID, proposedBy, writesMode string) (Record, Record, error) {
	rec, err := rt.Store.GetAction(ctx, tenantID, actionID)
	if err != nil {
		return Record{}, Record{}, err
	}
	if rec.State == StateCompensationPending {
		comp, err := rt.Store.GetAction(ctx, tenantID, rec.CompensationID)
		return rec, comp, err
	}
	if rec.CompensatesID != "" {
		return rec, Record{}, fmt.Errorf("%w: a compensation cannot be compensated", ErrInvalidState)
	}
	if rec.State != StateDegraded {
		return rec, Record{}, errState(rec, StateDegraded)
	}
	exec, ok := rt.Registry.Lookup(rec.ActionName)
	if !ok || !matchesExecutor(rec, exec) || !exec.Descriptor().SupportsRollback || exec.Descriptor().Compensation == "" {
		return rec, Record{}, fmt.Errorf("%w: %s has no compensation", ErrUnsupported, rec.ActionName)
	}
	planner, ok := exec.(CompensationPlanner)
	if !ok {
		return rec, Record{}, fmt.Errorf("%w: %s has no provider compensation planner", ErrUnsupported, rec.ActionName)
	}
	if rec.DryRun || rec.DispatchClass != ConfirmedApplied {
		return rec, Record{}, fmt.Errorf("%w: compensation requires a confirmed mutation", ErrPrecondition)
	}
	cctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	plan, err := planner.PlanCompensation(cctx, rec)
	if err != nil {
		return rec, Record{}, err
	}
	if plan.TargetUID == "" || plan.TargetVersion == "" || len(plan.Args) == 0 ||
		(rec.TargetUID != "" && rec.TargetUID != plan.TargetUID) {
		return rec, Record{}, fmt.Errorf("%w: compensation target or previous state could not be pinned", ErrPrecondition)
	}
	comp, err := rt.Propose(ctx, ProposeRequest{TenantID: tenantID, WorkID: rec.WorkID, RunID: rec.RunID,
		StageID: rec.StageID, Generation: rec.Generation, Name: exec.Descriptor().Compensation, Target: rec.TargetRef,
		Args: plan.Args, ProposedBy: proposedBy, WritesMode: writesMode, CompensatesID: rec.ID,
		compensation: &plan, restoreEffectKey: rec.EffectKey})
	if err != nil {
		return rec, Record{}, err
	}
	rec, err = rt.Store.GetAction(ctx, tenantID, rec.ID)
	return rec, comp, err
}

func (rt *Runtime) SettleCompensation(ctx context.Context, tenantID, actionID string) (Record, error) {
	rec, err := rt.Store.GetAction(ctx, tenantID, actionID)
	if err != nil || rec.State != StateCompensationPending {
		return rec, err
	}
	comp, err := rt.Store.GetAction(ctx, tenantID, rec.CompensationID)
	if err != nil {
		return rec, err
	}
	prev := rec.Version
	switch comp.State {
	case StateVerified:
		rec.State = StateCompensated
	case StateRejected, StateFailed, StateDegraded:
		rec.State, rec.Reason = StateDegraded, "compensation "+comp.ID+" ended "+string(comp.State)
	default:
		return rec, nil
	}
	rec.UpdatedAt = rt.now()
	return rt.Store.UpdateAction(ctx, rec, prev)
}
