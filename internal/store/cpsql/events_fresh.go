package cpsql

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"go-sre-harness/internal/eventing"
	"go-sre-harness/internal/work"
)

type FreshCorrelation struct {
	Rule   eventing.Rule
	Create work.NewWork
	Now    time.Time
}

// The planner must be deterministic for the given policy and do no I/O. A
// declined batch is released intact for the durable lease path.
func (s *Store) TryCorrelateFresh(ctx context.Context, limit int, plan func([]eventing.Record) (FreshCorrelation, bool, error)) ([]eventing.Decision, bool, error) {
	if s.d != Postgres || limit < 2 {
		return nil, false, nil
	}
	if limit > eventing.MaxCorrelationBatch || plan == nil || s.eventTx != nil {
		return nil, false, eventing.ErrInvalid
	}
	var decisions []eventing.Decision
	var handled bool
	err := s.tx(ctx, func(tx *sql.Tx) error {
		handled, decisions = false, nil
		records, err := s.lockDue(ctx, tx, limit)
		if err != nil {
			return err
		}
		if len(records) == 0 {
			handled = true
			return nil
		}
		if len(records) < 2 {
			return nil
		}
		for _, r := range records {
			if r.State != eventing.StateNew || r.Attempts != 0 || r.LeaseEpoch != 0 || r.LeaseOwner != "" || r.LeaseUntil != nil || r.NextAttemptAt != nil {
				return nil
			}
		}
		batch, ok, err := plan(records)
		if err != nil || !ok {
			return err
		}
		decisions, err = s.correlateBatch(ctx, tx, records, batch.Rule, &batch.Create, batch.Now, lockedBatch)
		handled = len(decisions) > 0
		return err
	})
	if errors.Is(err, errRetryCreate) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return decisions, handled, nil
}

func (s *Store) lockDue(ctx context.Context, tx *sql.Tx, limit int) ([]eventing.Record, error) {
	const maxDecodedBytes = 4 << 20
	if _, err := tx.ExecContext(ctx, "SET LOCAL enable_sort=off"); err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT `+inboxCols+` FROM event_inbox WHERE `+inboxPending+` AND `+inboxDue+` <= statement_timestamp()
 AND updated_at <= statement_timestamp() ORDER BY `+inboxDue+`,received_at,id LIMIT $1 FOR UPDATE SKIP LOCKED`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var records []eventing.Record
	remaining := maxDecodedBytes
	for rows.Next() {
		r, size, err := scanInboxSize(rows)
		if err != nil {
			return nil, err
		}
		remaining -= size
		if remaining < 0 && len(records) > 0 {
			if err := rows.Close(); err != nil {
				return nil, err
			}
			break
		}
		records = append(records, r)
	}
	return records, rows.Err()
}
