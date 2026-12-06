package cpsql

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/work"
)

func (s *Store) linkCompensation(ctx context.Context, tx *sql.Tx, w *work.Work, next action.Record) (*action.Record, error) {
	original, err := s.originalAction(ctx, tx, next)
	if err != nil {
		return nil, err
	}
	if next.State != action.StateWaitingApproval || next.Approvals < 1 || next.TargetUID == "" || next.TargetVersion == "" ||
		next.RestoreEffectKey != original.EffectKey || next.TargetRef != original.TargetRef || next.LockKey() != original.LockKey() ||
		next.Generation != original.Generation || next.StageID != original.StageID ||
		(original.TargetUID != "" && next.TargetUID != original.TargetUID) {
		return nil, fmt.Errorf("%w: compensation differs from the applied action", action.ErrPrecondition)
	}
	if original.State == action.StateCompensationPending {
		pending, err := scanRecord(tx.QueryRowContext(ctx, s.q(`SELECT record, version FROM work_actions
			WHERE tenant_id=? AND id=?`), next.TenantID, original.CompensationID))
		return &pending, err
	}
	if w.Status != work.StatusActive && w.Status != work.StatusBlocked {
		return nil, fmt.Errorf("%w: Work cannot start a compensation from %s", action.ErrPrecondition, w.Status)
	}
	if next.StageID != "" {
		stage, ok := w.CurrentStage()
		var state struct {
			ActionID   string `json:"action_id"`
			StageID    string `json:"stage_id"`
			Generation int    `json:"generation"`
		}
		if !ok || json.Unmarshal(w.StageState, &state) != nil || stage.ID != next.StageID || state.StageID != next.StageID ||
			state.Generation != next.Generation || state.ActionID != original.ID {
			return nil, fmt.Errorf("%w: original action is outside the current Work stage", action.ErrPrecondition)
		}
	}
	active := *w
	active.Status = work.StatusActive
	if _, err := s.validateActionDispatch(ctx, tx, active, next); err != nil {
		return nil, err
	}
	if original.State != action.StateDegraded || original.DryRun || original.DispatchClass != action.ConfirmedApplied {
		return nil, fmt.Errorf("%w: original action cannot be compensated", action.ErrInvalidState)
	}
	original.State, original.CompensationID, original.UpdatedAt = action.StateCompensationPending, next.ID, next.UpdatedAt
	return nil, s.putOriginalAction(ctx, tx, w, original, action.StateDegraded)
}

func (s *Store) wakeCompensation(ctx context.Context, tx *sql.Tx, w work.Work, now time.Time) error {
	if w.Status == work.StatusBlocked {
		if err := s.appendEvents(ctx, tx, &w, "system", "action-runtime", now, []work.NewEvent{{
			Type: "work.status_changed", Payload: map[string]any{"from": w.Status, "to": work.StatusActive,
				"generation": w.Generation, "reason": "compensation proposed"},
		}}); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, s.q(`UPDATE agent_works SET status=?, wake_at=?, lease_owner=NULL, lease_until=NULL,
		last_event_seq=?, version=version+1, updated_at=?
		WHERE tenant_id=? AND id=?`), string(work.StatusActive), s.t(now), w.LastSeq, s.t(now), w.TenantID, w.ID); err != nil {
		return err
	}
	return s.enqueueWorkWake(ctx, tx, w.TenantID, w.ID, now)
}

func (s *Store) checkCompensationDispatch(ctx context.Context, tx *sql.Tx, rec action.Record) error {
	original, err := s.originalAction(ctx, tx, rec)
	if err != nil {
		return err
	}
	if original.State != action.StateCompensationPending || original.CompensationID != rec.ID ||
		rec.RestoreEffectKey == "" || rec.RestoreEffectKey != original.EffectKey || rec.BreakGlass != nil ||
		!rec.ApprovalsSatisfied(max(rec.Approvals, 1), false, true, nil, s.now()) {
		return fmt.Errorf("%w: compensation no longer has an approved link to the original action", action.ErrPrecondition)
	}
	return nil
}

func (s *Store) settleCompensationResult(ctx context.Context, tx *sql.Tx, w *work.Work, rec action.Record) error {
	if rec.CompensatesID == "" || rec.RestoreEffectKey == "" {
		return nil
	}
	var state action.State
	switch rec.State {
	case action.StateVerified:
		state = action.StateCompensated
	case action.StateRejected, action.StateFailed, action.StateDegraded:
		state = action.StateDegraded
	default:
		return nil
	}
	original, err := s.originalAction(ctx, tx, rec)
	if err != nil {
		return err
	}
	if original.State != action.StateCompensationPending || original.CompensationID != rec.ID {
		return nil
	}
	original.State, original.UpdatedAt = state, rec.UpdatedAt
	original.Reason = "compensation " + rec.ID + " ended " + string(rec.State)
	return s.putOriginalAction(ctx, tx, w, original, action.StateCompensationPending)
}

func (s *Store) originalAction(ctx context.Context, tx *sql.Tx, rec action.Record) (action.Record, error) {
	return scanRecord(tx.QueryRowContext(ctx, s.q(`SELECT record, version FROM work_actions
		WHERE tenant_id=? AND id=? AND work_id=?`), rec.TenantID, rec.CompensatesID, rec.WorkID))
}

func (s *Store) putOriginalAction(ctx context.Context, tx *sql.Tx, w *work.Work, original action.Record, previous action.State) error {
	version := original.Version
	original.Version++
	result, err := tx.ExecContext(ctx, s.q(`UPDATE work_actions SET state=?, record=?, version=?, updated_at=?
		WHERE tenant_id=? AND id=? AND version=?`), string(original.State), js(original), original.Version, s.t(original.UpdatedAt),
		original.TenantID, original.ID, version)
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		return action.ErrVersionConflict
	}
	return s.appendActionAudit(ctx, tx, w, original, previous)
}
