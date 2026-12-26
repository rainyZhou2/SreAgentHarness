package cpsql

import (
	"context"
	"database/sql"
	"time"

	"go-sre-harness/internal/work"
)

// CreateImprovements serializes a bounded batch on its source. A conflicting
// receipt rolls back all new Works, including their goals and initial events.
func (s *Store) CreateImprovements(ctx context.Context, src work.Work, batch []work.NewWork) ([]work.Work, error) {
	if len(batch) == 0 || len(batch) > work.MaxImprovements {
		return nil, work.ErrInvalid
	}
	for i := range batch {
		n := &batch[i]
		if n.TenantID != src.TenantID || n.Goal.Labels["source_work"] != src.ID {
			return nil, work.ErrInvalid
		}
		if err := n.Prepare(); err != nil {
			return nil, err
		}
	}
	out := make([]work.Work, len(batch))
	err := s.tx(ctx, func(tx *sql.Tx) error {
		live, err := s.lockWork(ctx, tx, src.TenantID, src.ID)
		if err != nil {
			return err
		}
		if !live.Status.Terminal() || live.Version != src.Version || live.Generation != src.Generation {
			return work.ErrVersionConflict
		}
		for i, n := range batch {
			if err := n.Goal.ValidateImprovementSource(live); err != nil {
				return err
			}
			n.Now = s.now()
			w, _, err := s.createOnce(ctx, tx, n)
			if err != nil {
				return err
			}
			out[i] = w
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Store) syncImprovementDeadline(ctx context.Context, tx *sql.Tx, w work.Work) error {
	due := w.Goal.Deadline
	if w.Status.Terminal() || (w.Reason == work.ImprovementOverdueReason || w.Reason == work.ImprovementReviewReason) && w.ImprovementOverdue(s.now()) {
		due = nil
	}
	_, err := tx.ExecContext(ctx, s.q("UPDATE agent_works SET improvement_due_at=? WHERE tenant_id=? AND id=?"), s.tp(due), w.TenantID, w.ID)
	return err
}

func (s *Store) DueImprovements(ctx context.Context, at time.Time) ([]work.Work, error) {
	rows, err := s.db.QueryContext(ctx, s.q(`SELECT `+workCols+` FROM agent_works WHERE improvement_due_at<=?
 AND status NOT IN ('SUCCEEDED','FAILED','CANCELLED') ORDER BY improvement_due_at,tenant_id,id LIMIT 100`), s.t(at))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []work.Work
	for rows.Next() {
		w, err := scanWork(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, w)
	}
	return out, rows.Err()
}
