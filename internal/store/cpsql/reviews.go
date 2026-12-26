package cpsql

import (
	"context"
	"errors"

	"go-sre-harness/internal/action"
)

func (s *Store) reviewClock() string {
	if s.d == Postgres {
		return "clock_timestamp()"
	}
	return "CAST(unixepoch('subsec') * 1000000 AS INTEGER)"
}

func (s *Store) PendingReviews(ctx context.Context, tenant, after string, limit int) ([]action.Record, error) {
	if tenant == "" || limit < 1 || limit > 128 {
		return nil, errors.New("invalid pending review page")
	}
	q := `SELECT record,version FROM work_actions WHERE tenant_id=? AND state='WAITING_APPROVAL' AND (review_until IS NULL OR review_until<=` + s.reviewClock() + ")"
	args := []any{tenant}
	if after != "" {
		q += " AND id>?"
		args = append(args, after)
	}
	rows, err := s.db.QueryContext(ctx, s.q(q+" ORDER BY id LIMIT ?"), append(args, limit)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanRecords(rows)
}

// The action version fences stale reviewers without blocking a human vote.
func (s *Store) ClaimReview(ctx context.Context, tenant, id string, version int64) (action.Record, error) {
	now, ttl := s.reviewClock(), "60000000"
	if s.d == Postgres {
		ttl = "interval '60 seconds'"
	}
	q := "UPDATE work_actions SET version=version+1, review_until=" + now + "+" + ttl + `
 WHERE tenant_id=? AND id=? AND version=? AND state='WAITING_APPROVAL'
 AND (review_until IS NULL OR review_until<=` + now + `) RETURNING record,version`
	r, err := scanRecord(s.db.QueryRowContext(ctx, s.q(q), tenant, id, version))
	if errors.Is(err, action.ErrNotFound) {
		return action.Record{}, action.ErrVersionConflict
	}
	return r, err
}

func (s *Store) UpdateReviewedAction(ctx context.Context, r action.Record, version, workVersion int64) (action.Record, error) {
	if workVersion <= 0 {
		return action.Record{}, action.ErrVersionConflict
	}
	return s.updateAction(ctx, r, version, nil, workVersion)
}
