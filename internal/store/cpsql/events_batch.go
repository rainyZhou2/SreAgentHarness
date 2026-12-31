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

func (s *Store) insertEventRows(ctx context.Context, tx *sql.Tx, insert string, count int, args []any) error {
	if count < 1 || count > eventing.MaxCorrelationBatch || len(args)%count != 0 {
		return eventing.ErrInvalid
	}
	row := "(" + placeholders(len(args)/count) + ")"
	res, err := tx.ExecContext(ctx, s.q(insert+row+strings.Repeat(","+row, count-1)), args...)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err == nil && n != int64(count) {
		return eventing.ErrInvalid
	}
	return err
}

func groupRequest(rule eventing.Rule, rec eventing.Record, now time.Time) CorrelateRequest {
	env := rec.Envelope
	return CorrelateRequest{
		TenantID: env.TenantID, GroupKey: rule.WorkGroup(&env), Rule: rule.Name, Window: rule.Window.D(), Now: now,
		EventID: rec.InboxID, CorrelationID: env.CorrelationID, CorrelationKey: env.CorrelationKey,
		Payload: rule.AttachmentPayload(rec),
	}
}

// CompleteCorrelated only accepts a contiguous run of ordinary deliveries.
// No decisions means a watch needs the individual routing path.
func (s *Store) CompleteCorrelated(ctx context.Context, claims []eventing.Record, rule eventing.Rule, create *work.NewWork, now time.Time) ([]eventing.Decision, error) {
	var decisions []eventing.Decision
	for range 4 {
		err := s.tx(ctx, func(tx *sql.Tx) error {
			var err error
			decisions, err = s.correlateBatch(ctx, tx, claims, rule, create, now, leasedBatch)
			return err
		})
		if errors.Is(err, errRetryCreate) && ctx.Err() == nil {
			continue
		}
		if err != nil {
			return nil, err
		}
		return decisions, nil
	}
	return nil, work.ErrVersionConflict
}

type batchOwnership uint8

const (
	leasedBatch batchOwnership = iota
	lockedBatch
)

func (s *Store) correlateBatch(ctx context.Context, tx *sql.Tx, claims []eventing.Record, rule eventing.Rule, create *work.NewWork, now time.Time, mode batchOwnership) ([]eventing.Decision, error) {
	maxRows := eventing.MaxBatch
	if mode == lockedBatch {
		maxRows = eventing.MaxCorrelationBatch
	}
	if len(claims) < 2 || len(claims) > maxRows || now.IsZero() || rule.Window <= 0 || rule.Lookback != 0 || rule.Key == eventing.KeySymptom ||
		(rule.Action != eventing.ActionCreate && rule.Action != eventing.ActionAttach) || (create != nil) != (rule.Action == eventing.ActionCreate) {
		return nil, eventing.ErrInvalid
	}
	first, version := claims[0], rule.Version()
	if create != nil && (create.SourceEvent != first.InboxID || create.TenantID != first.Envelope.TenantID) {
		return nil, eventing.ErrInvalid
	}
	requests := make([]CorrelateRequest, len(claims))
	for i, r := range claims {
		e := r.Envelope
		requests[i] = groupRequest(rule, r, now)
		if mode == leasedBatch && (r.LeaseOwner == "" || r.LeaseOwner != first.LeaseOwner || r.LeaseEpoch < 1 || r.State != eventing.StateNew && r.State != eventing.StateFailed) {
			return nil, eventing.ErrInvalid
		}
		if r.CanonicalDigest == "" || e.TenantID != first.Envelope.TenantID || e.Source != first.Envelope.Source || e.Type != first.Envelope.Type ||
			e.SubjectRef != first.Envelope.SubjectRef || e.Trigger || e.PayloadStored || e.ExpiresAt != nil || requests[i].GroupKey != requests[0].GroupKey {
			return nil, eventing.ErrInvalid
		}
		if r.RoutingVersion != version || !rule.Match.Match(&e) {
			return nil, eventing.ErrRuleChanged
		}
	}
	requests[0].Create = create
	scoped := *s
	scoped.snapshot, scoped.eventTx, scoped.ownsDB = tx, &eventTransaction{tx: tx}, false
	watches, err := scoped.ActiveEventWatches(ctx, first.Envelope.TenantID, 1)
	if err != nil || len(watches) != 0 {
		return nil, err
	}
	if mode == leasedBatch {
		if err := s.lockBatch(ctx, tx, claims); err != nil {
			return nil, err
		}
	}
	w, results, err := scoped.correlateOnce(ctx, requests)
	if err != nil {
		return nil, err
	}
	wakes := scoped.eventTx.wakes
	state := eventing.StateProcessed
	decidedAt := workTimestamp(s.now())
	decisions := make([]eventing.Decision, len(claims))
	for i, result := range results {
		d := eventing.Decision{TenantID: first.Envelope.TenantID, InboxID: claims[i].InboxID, RuleName: rule.Name, RuleVersion: version,
			Decision: result, GroupKey: requests[i].GroupKey, At: decidedAt}
		if result == CorrNoWork {
			state = eventing.StateIgnored
			d.Basis, d.Reason = "none", eventing.NoOpenWorkReason
		} else {
			d.ChooseGroupWork(w.ID)
			if result == CorrCreated || result == CorrAttached {
				if len(wakes) == 0 || wakes[0].WorkID != w.ID {
					return nil, eventing.ErrInvalid
				}
				d.Wakes, wakes = wakes[:1:1], wakes[1:]
			}
		}
		decisions[i] = d
	}
	if len(wakes) != 0 {
		return nil, eventing.ErrInvalid
	}
	if err := s.finishBatch(ctx, tx, claims, decisions, state, mode); err != nil {
		return nil, err
	}
	return decisions, nil
}

// Keep the same lock order as CompleteEvent (Inbox, group, Work). The final
// write checks each epoch and deadline again after waiting on the group.
func (s *Store) lockBatch(ctx context.Context, tx *sql.Tx, claims []eventing.Record) error {
	if s.d == SQLite {
		return nil
	}
	args := []any{claims[0].Envelope.TenantID, claims[0].LeaseOwner}
	for _, claim := range claims {
		args = append(args, claim.InboxID)
	}
	var n int
	err := tx.QueryRowContext(ctx, s.q(`SELECT COUNT(*) FROM (SELECT id FROM event_inbox
 WHERE tenant_id IS NOT DISTINCT FROM ? AND lease_owner=? AND id IN (`+placeholders(len(claims))+`)
 AND lease_until>clock_timestamp() ORDER BY id FOR UPDATE) locked`), args...).Scan(&n)
	if err == nil && n != len(claims) {
		return work.ErrLeaseLost
	}
	return err
}

func (s *Store) finishBatch(ctx context.Context, tx *sql.Tx, claims []eventing.Record, decisions []eventing.Decision, state string, mode batchOwnership) error {
	claimRow, deadline := "(?,?,?,?,?,?)", "?"
	if s.d == Postgres {
		claimRow = "(?::uuid,?::bigint,?::text,?::text,?::text,?::text)"
		deadline = "clock_timestamp()"
	}
	receiptArgs := make([]any, 0, 8*len(claims))
	claimArgs := make([]any, 0, 6*len(claims)+6)
	for i, r := range claims {
		item := decisions[i]
		receiptArgs = append(receiptArgs, item.TenantID, r.InboxID, nullStr(item.RuleName), nullStr(item.RuleVersion),
			item.Decision, nullStr(item.WorkID), js(item), s.t(item.At))
		claimArgs = append(claimArgs, r.InboxID, r.LeaseEpoch, r.State, r.RoutingVersion, r.CanonicalDigest, item.Decision)
	}
	const insert = `INSERT INTO event_correlation_decisions (tenant_id,inbox_id,rule_name,rule_version,decision,work_id,detail,created_at) VALUES `
	if err := s.insertEventRows(ctx, tx, insert, len(claims), receiptArgs); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	d := decisions[0]
	claimArgs = append(claimArgs, state, nullStr(d.WorkID), s.t(d.At), d.TenantID)
	epoch, guard := "", " AND lease_owner=? AND lease_until>"+deadline
	if mode == lockedBatch {
		epoch = ",lease_epoch=lease_epoch+1"
		guard = " AND lease_owner IS NULL AND lease_until IS NULL AND lease_epoch=0 AND processing_state='NEW'"
	} else {
		claimArgs = append(claimArgs, claims[0].LeaseOwner)
		if s.d == SQLite {
			claimArgs = append(claimArgs, s.t(s.now()))
		}
	}
	update := `WITH batch(inbox_id,epoch,state,version,digest,result) AS (VALUES ` + claimRow + strings.Repeat(","+claimRow, len(claims)-1) + `)
 UPDATE event_inbox SET processing_state=?,decision=batch.result,work_id=?,last_error=NULL,lease_owner=NULL,lease_until=NULL,
 next_attempt_at=NULL,attempts=attempts+1,updated_at=?` + epoch + ` FROM batch
 WHERE event_inbox.id=batch.inbox_id AND tenant_id IS NOT DISTINCT FROM ? AND lease_epoch=batch.epoch
 AND processing_state=batch.state AND routing_version=batch.version AND canonical_digest=batch.digest` + guard
	res, err := tx.ExecContext(ctx, s.q(update), claimArgs...)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err == nil && n != int64(len(claims)) {
		return work.ErrLeaseLost
	}
	return err
}
