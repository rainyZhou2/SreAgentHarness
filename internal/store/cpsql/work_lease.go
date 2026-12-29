package cpsql

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"go-sre-harness/internal/work"
)

func (s *Store) workDue(now time.Time) (string, []any) {
	if s.d == Postgres {
		return "wake_at <= statement_timestamp() AND (lease_until IS NULL OR lease_until <= statement_timestamp())", nil
	}
	return "wake_at <= ? AND (lease_until IS NULL OR lease_until <= ?)", []any{s.t(now), s.t(now)}
}

func (s *Store) claimWork(ctx context.Context, tx *sql.Tx, id, owner string, now time.Time, lease time.Duration) (work.Work, error) {
	due, times := s.workDue(now)
	return scanWork(tx.QueryRowContext(ctx, `UPDATE agent_works SET lease_owner=?,lease_epoch=lease_epoch+1,lease_until=?
        WHERE id=? AND `+due+` RETURNING `+workCols, append([]any{owner, s.t(now.Add(lease)), id}, times...)...))
}

// Use the time of the write, even when the transaction waited for locks.
func (s *Store) workLeaseGuard(owner string, epoch int64) (string, []any) {
	const guard = ` AND lease_owner=? AND lease_epoch=? AND lease_until > `
	if s.d == Postgres {
		return guard + "clock_timestamp()", []any{owner, epoch}
	}
	return guard + "?", []any{owner, epoch, s.t(s.now())}
}

func checkWorkLease[R rowScanner](ctx context.Context, s *Store, query rowQuery[R], w work.Work, owner string, epoch int64) error {
	if owner == "" || epoch <= 0 || w.LeaseOwner != owner || w.LeaseEpoch != epoch || w.LeaseUntil == nil {
		return work.ErrLeaseLost
	}
	if s.d == Postgres {
		var live bool
		if err := query(ctx, "SELECT clock_timestamp() < $1", *w.LeaseUntil).Scan(&live); err != nil {
			return err
		}
		if !live {
			return work.ErrLeaseLost
		}
	} else if !w.LeaseUntil.After(s.now()) {
		return work.ErrLeaseLost
	}
	return nil
}

// A zero retryAt preserves a concurrent command's schedule.
func (s *Store) ReleaseWork(ctx context.Context, tenantID, workID, owner string, epoch int64, retryAt time.Time) error {
	if owner == "" || epoch <= 0 {
		return work.ErrLeaseLost
	}
	return s.tx(ctx, func(tx *sql.Tx) error {
		guard, args := s.workLeaseGuard(owner, epoch)
		var wake ts
		err := tx.QueryRowContext(ctx, s.q(`UPDATE agent_works SET lease_owner=NULL, lease_until=NULL,
			wake_at=CASE WHEN status IN ('SUCCEEDED','FAILED','CANCELLED') THEN NULL
				WHEN status='SUSPENDED' THEN wake_at ELSE COALESCE(?,wake_at) END
			WHERE tenant_id=? AND id=?`+guard+` RETURNING wake_at`),
			append([]any{s.tp(&retryAt), tenantID, workID}, args...)...).Scan(&wake)
		if errors.Is(err, sql.ErrNoRows) {
			return work.ErrLeaseLost
		}
		if err != nil {
			return err
		}
		now := s.now()
		if !wake.Valid || wake.T.After(now) {
			return nil
		}
		return s.enqueueWorkWake(ctx, tx, tenantID, workID, now)
	})
}
