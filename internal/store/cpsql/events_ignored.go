package cpsql

import (
	"context"
	"database/sql"
	"strings"

	"go-sre-harness/internal/eventing"
	"go-sre-harness/internal/work"
)

// CompleteIgnored commits side-effect-free decisions only when no event
// watch needs matching. One stale claim rolls back the entire group.
func (s *Store) CompleteIgnored(ctx context.Context, claims []eventing.Record, decisions []eventing.Decision) (bool, error) {
	if len(claims) < 2 || len(claims) > eventing.MaxBatch || len(decisions) != len(claims) {
		return false, eventing.ErrInvalid
	}
	first, d := claims[0], decisions[0]
	if first.LeaseOwner == "" || d.Decision != "no_rule" || d.At.IsZero() {
		return false, eventing.ErrInvalid
	}
	claimRow, deadline := "(?,?,?,?,?)", "?"
	if s.d == Postgres {
		claimRow = "(?::uuid,?::bigint,?::text,?::text,?::text)"
		deadline = "clock_timestamp()"
	}
	var receiptArgs, claimArgs []any
	for i, r := range claims {
		item := decisions[i]
		if r.Envelope.TenantID != d.TenantID || r.LeaseOwner != first.LeaseOwner || r.LeaseEpoch < 1 || r.State != eventing.StateNew && r.State != eventing.StateFailed ||
			item.TenantID != d.TenantID || item.InboxID != r.InboxID || item.Decision != d.Decision || !item.At.Equal(d.At) ||
			item.Basis != "none" || len(item.Candidates) > 0 || item.GroupKey != "" || r.RoutingVersion != eventing.UnmatchedVersion || r.CanonicalDigest == "" ||
			item.WorkID != "" || item.RuleName != "" || item.RuleVersion != "" || item.Alert != nil || item.Storm != nil || len(item.Wakes) > 0 {
			return false, eventing.ErrInvalid
		}
		receiptArgs = append(receiptArgs, item.TenantID, r.InboxID, item.Decision, js(item), s.t(item.At))
		claimArgs = append(claimArgs, r.InboxID, r.LeaseEpoch, r.State, r.RoutingVersion, r.CanonicalDigest)
	}
	claimArgs = append(claimArgs, d.Decision, s.t(d.At), d.TenantID, first.LeaseOwner)
	receipts := `INSERT INTO event_correlation_decisions (tenant_id,inbox_id,decision,detail,created_at) VALUES (?,?,?,?,?)` + strings.Repeat(",(?,?,?,?,?)", len(decisions)-1)
	update := `WITH batch(inbox_id,epoch,state,version,digest) AS (VALUES ` + claimRow + strings.Repeat(","+claimRow, len(claims)-1) + `)
 UPDATE event_inbox SET processing_state='IGNORED',decision=?,work_id=NULL,last_error=NULL,lease_owner=NULL,lease_until=NULL,
 next_attempt_at=NULL,attempts=attempts+1,updated_at=? FROM batch
 WHERE event_inbox.id=batch.inbox_id AND tenant_id IS NOT DISTINCT FROM ? AND lease_owner=? AND lease_epoch=batch.epoch
 AND processing_state=batch.state AND routing_version=batch.version AND canonical_digest=batch.digest AND lease_until>` + deadline
	var done bool
	err := s.tx(ctx, func(tx *sql.Tx) error {
		done = false
		scoped := *s
		scoped.snapshot = tx
		watches, err := scoped.ActiveEventWatches(ctx, d.TenantID, 1)
		if err != nil || len(watches) != 0 {
			return err
		}
		inserted, err := tx.ExecContext(ctx, s.q(receipts), receiptArgs...)
		if err != nil {
			return err
		}
		n, err := inserted.RowsAffected()
		if err != nil {
			return err
		}
		if n != int64(len(decisions)) {
			return eventing.ErrInvalid
		}
		if err = ctx.Err(); err != nil {
			return err
		}
		args := claimArgs
		if s.d == SQLite {
			args = append(args, s.t(s.now()))
		}
		res, err := tx.ExecContext(ctx, s.q(update), args...)
		if err != nil {
			return err
		}
		n, err = res.RowsAffected()
		if err != nil {
			return err
		}
		if n != int64(len(claims)) {
			return work.ErrLeaseLost
		}
		done = true
		return nil
	})
	return done && err == nil, err
}
