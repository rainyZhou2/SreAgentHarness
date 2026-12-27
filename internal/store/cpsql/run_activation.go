package cpsql

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"go-sre-harness/internal/work"
)

// CheckRunActivation inspects authority without activating the reservation.
func (s *Store) CheckRunActivation(ctx context.Context, req work.RunActivation) error {
	return s.tx(ctx, func(tx *sql.Tx) error { return s.checkRunActivation(ctx, tx, req) })
}

func (s *Store) checkRunActivation(ctx context.Context, tx *sql.Tx, req work.RunActivation) error {
	_, err := CheckActivationTx(ctx, s, tx.QueryRowContext, req)
	return err
}

// CheckActivationTx holds the Work and ancestor locks in the caller's transaction.
func CheckActivationTx[R rowScanner](ctx context.Context, s *Store, query rowQuery[R], req work.RunActivation) (time.Time, error) {
	if req.ExpectedVersion <= 0 || req.LeaseOwner == "" || req.Generation <= 0 || req.StageID == "" || req.RunID == "" {
		return time.Time{}, fmt.Errorf("%w: incomplete run activation authority", work.ErrInvalid)
	}
	w, err := lockWorkRow(ctx, s, query, req.TenantID, req.WorkID)
	if err != nil {
		return time.Time{}, err
	}
	if w.Version != req.ExpectedVersion {
		return time.Time{}, work.ErrVersionConflict
	}
	stage, ok := w.CurrentStage()
	if w.Status != work.StatusActive || w.Generation != req.Generation || !ok || stage.ID != req.StageID {
		return time.Time{}, fmt.Errorf("%w: inactive run owner", work.ErrInvalid)
	}
	lineage, err := lockWorkAncestors(ctx, s, query, w)
	if err != nil {
		return time.Time{}, err
	}
	for _, owner := range lineage {
		if owner.NeedsAssignment(s.now()) {
			return time.Time{}, fmt.Errorf("%w: improvement needs assignment", work.ErrInvalid)
		}
	}
	if err := checkWorkAuthority(ctx, s, query, lineage, req.Generation); err != nil {
		return time.Time{}, err
	}
	var n int
	if err := query(ctx, s.q(`SELECT count(*) FROM work_run_links
		WHERE tenant_id=? AND work_id=? AND run_id=? AND role='owner' AND generation=? AND stage_id=?`),
		req.TenantID, req.WorkID, req.RunID, req.Generation, req.StageID).Scan(&n); err != nil {
		return time.Time{}, err
	}
	if n != 1 {
		return time.Time{}, fmt.Errorf("%w: run reservation has no matching owner link", work.ErrInvalid)
	}
	if w.LeaseOwner != req.LeaseOwner || w.LeaseUntil == nil || !w.LeaseUntil.After(s.now()) {
		return time.Time{}, work.ErrLeaseLost
	}
	return *w.LeaseUntil, nil
}

func (s *Store) CheckSharedActivation(ctx context.Context, tx *sql.Tx, req work.RunActivation) error {
	if s.d != SQLite || s.ownsDB {
		return fmt.Errorf("%w: requires shared SQLite", work.ErrInvalid)
	}
	if _, err := tx.ExecContext(ctx, "UPDATE agent_works SET version=version WHERE tenant_id=? AND id=?", req.TenantID, req.WorkID); err != nil {
		return err
	}
	return s.checkRunActivation(ctx, tx, req)
}
