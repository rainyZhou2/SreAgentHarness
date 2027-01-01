package cpsql

import (
	"context"
	"database/sql"
	"errors"
	"strings"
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
	rows, err := tx.QueryContext(ctx, `SELECT `+s.inboxCols()+` FROM event_inbox WHERE `+inboxPending+` AND `+inboxDue+` <= statement_timestamp()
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

func (s *Store) finishFresh(ctx context.Context, tx *sql.Tx, claims []eventing.Record, decisions []eventing.Decision, state string) error {
	args := make([]any, 0, 4*len(claims)+6)
	for i, r := range claims {
		args = append(args, r.InboxID, r.CanonicalDigest, decisions[i].Decision, js(decisions[i]))
	}
	first := decisions[0]
	args = append(args, state, first.WorkID, first.At, first.TenantID, first.RuleVersion, first.RuleName)
	res, err := tx.ExecContext(ctx, s.q(freshCompletionSQL(len(claims))), args...)
	if err != nil {
		return err
	}
	return checkBatchSize(res, len(claims))
}

func freshCompletionSQL(count int) string {
	// Keep the non-null tenant and state checks as filters. A pending-index
	// scan under the Work lock scales with the backlog when statistics lag.
	const row = "(?::uuid,?::text,?::text,?::jsonb)"
	return `WITH batch(id,digest,result,detail) AS (VALUES ` + row + strings.Repeat(","+row, count-1) + `),
 completed AS (
 UPDATE event_inbox i SET processing_state=?,decision=b.result,work_id=?,last_error=NULL,
 attempts=1,lease_epoch=1,updated_at=? FROM batch b
 WHERE i.id=b.id AND i.tenant_id IS NOT DISTINCT FROM ? AND i.routing_version=? AND i.canonical_digest=b.digest
 AND i.processing_state IS NOT DISTINCT FROM 'NEW' AND i.attempts=0 AND i.lease_epoch=0 AND i.lease_owner IS NULL
 AND i.lease_until IS NULL AND i.next_attempt_at IS NULL
 RETURNING i.tenant_id,i.id,i.routing_version,i.decision,i.work_id,b.detail,i.updated_at)
 INSERT INTO event_correlation_decisions (tenant_id,inbox_id,rule_name,rule_version,decision,work_id,detail,created_at)
 SELECT tenant_id,id,?,routing_version,decision,work_id,detail,updated_at FROM completed`
}
