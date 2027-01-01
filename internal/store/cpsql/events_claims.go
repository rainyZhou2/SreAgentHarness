package cpsql

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/eventing"
	"go-sre-harness/internal/work"
)

const inboxDue = `COALESCE(lease_until,next_attempt_at,received_at)`
const inboxPending = `processing_state IN ('NEW','FAILED')`

func (s *Store) ClaimEvents(ctx context.Context, owner string, lease, age time.Duration, limit int) ([]eventing.Record, error) {
	return s.claimEvents(ctx, owner, lease, age, limit, "", "")
}

func (s *Store) ClaimEvent(ctx context.Context, tenant, id, owner string) (eventing.Record, bool, error) {
	if tenant == "" || !cpkit.ValidID(id) {
		return eventing.Record{}, false, work.ErrNotFound
	}
	recs, err := s.claimEvents(ctx, owner, InboxLease, 0, 1, tenant, id)
	if err != nil || len(recs) == 0 {
		return eventing.Record{}, false, err
	}
	return recs[0], true, nil
}

func (s *Store) claimEvents(ctx context.Context, owner string, lease, age time.Duration, limit int, tenant, id string) ([]eventing.Record, error) {
	if strings.TrimSpace(owner) == "" || len(owner) > 200 || lease < time.Millisecond || lease > time.Hour || age < 0 || limit < 1 || limit > 500 {
		return nil, eventing.ErrInvalid
	}
	var claimed []eventing.Record
	err := s.tx(ctx, func(tx *sql.Tx) error {
		claimed = nil
		now := s.now()
		due := "?"
		cutoff := "?"
		expiration := "?"
		args := []any{s.t(now), s.t(now.Add(-age))}
		var deadline any = s.t(now.Add(lease))
		if s.d == Postgres {
			due = "statement_timestamp()"
			cutoff = "statement_timestamp() - ?::bigint * interval '1 microsecond'"
			expiration = "clock_timestamp() + ?::bigint * interval '1 microsecond'"
			args = []any{age.Microseconds()}
			deadline = lease.Microseconds()
		}
		pick := "id"
		update := " WHERE id IN (SELECT id FROM picked) AND " + inboxPending
		if s.d == Postgres {
			// SKIP LOCKED pins each tuple until commit. Never persist or reuse
			// ctid across statements, or join against the entire pending index.
			if id == "" {
				// A bitmap scan sorts every pending row before applying the
				// lease limit. Prefer the ordered due index for this claim only.
				if _, err := tx.ExecContext(ctx, "SET LOCAL enable_sort=off"); err != nil {
					return err
				}
			}
			pick = "ctid AS locked_row"
			update = " FROM picked WHERE event_inbox.ctid=picked.locked_row"
		}
		q := "SELECT " + pick + " FROM event_inbox WHERE " + inboxPending + ` AND ` + inboxDue + ` <= ` + due + ` AND updated_at <= ` + cutoff
		if id != "" {
			q += " AND " + s.inboxIdentity()
			args = append(args, tenant, id)
		}
		q += " ORDER BY " + inboxDue + ",received_at,id LIMIT ?" + s.skipLocked()
		rows, err := tx.QueryContext(ctx, s.q(`WITH picked AS (`+q+`) UPDATE event_inbox SET lease_owner=?, lease_epoch=lease_epoch+1, lease_until=`+expiration+update+` RETURNING `+s.inboxCols()), append(args, limit, owner, deadline)...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			rec, err := scanInbox(rows)
			if err != nil {
				return err
			}
			claimed = append(claimed, rec)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(claimed, func(a, b eventing.Record) int {
		if n := eventDue(a).Compare(eventDue(b)); n != 0 {
			return n
		}
		if n := a.ReceivedAt.Compare(b.ReceivedAt); n != 0 {
			return n
		}
		return strings.Compare(a.InboxID, b.InboxID)
	})
	return claimed, nil
}

func eventDue(r eventing.Record) time.Time {
	if r.NextAttemptAt != nil {
		return *r.NextAttemptAt
	}
	return r.ReceivedAt
}

func (s *Store) eventGuard(rec eventing.Record) (string, []any) {
	state := rec.State
	if state != eventing.StateNew && state != eventing.StateFailed {
		return "1=0", nil
	}
	q := s.inboxIdentity() + " AND processing_state=? AND lease_owner=? AND lease_epoch=? AND lease_until > "
	args := []any{rec.Envelope.TenantID, rec.InboxID, state, rec.LeaseOwner, rec.LeaseEpoch}
	if s.d == Postgres {
		return q + "clock_timestamp()", args
	}
	return q + "?", append(args, s.t(s.now()))
}

func eventUpdated(res sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err == nil && n != 1 {
		return work.ErrLeaseLost
	}
	return err
}

func (s *Store) FailEvent(ctx context.Context, rec eventing.Record, maxAttempts int, delay time.Duration, message string) error {
	if rec.LeaseEpoch <= 0 || rec.LeaseOwner == "" || maxAttempts <= 0 || delay <= 0 {
		return eventing.ErrInvalid
	}
	guard, args := s.eventGuard(rec)
	retry := "?"
	now := s.now()
	var due any = s.t(now.Add(delay))
	if s.d == Postgres {
		retry = "clock_timestamp() + ?::bigint * interval '1 microsecond'"
		due = delay.Microseconds()
	}
	return eventUpdated(s.db.ExecContext(ctx, s.q(`UPDATE event_inbox SET lease_owner=NULL,lease_until=NULL,
 processing_state=CASE WHEN attempts+1>=? THEN 'DEAD' ELSE 'FAILED' END,
 next_attempt_at=CASE WHEN attempts+1>=? THEN NULL ELSE `+retry+` END,
 attempts=attempts+1,last_error=?,updated_at=? WHERE `+guard), append([]any{maxAttempts, maxAttempts, due, cpkit.Truncate(message, 500), s.t(now)}, args...)...))
}

func (s *Store) ReplayEvent(ctx context.Context, tenant, id, version string) error {
	if !cpkit.ValidID(id) || version == "" {
		return eventing.ErrInvalid
	}
	res, err := s.db.ExecContext(ctx, s.q(`UPDATE event_inbox SET processing_state='NEW',attempts=0,last_error=NULL,next_attempt_at=NULL,
 routing_version=?,updated_at=? WHERE tenant_id=? AND id=? AND processing_state='DEAD' AND payload_purged_at IS NULL AND lease_owner IS NULL`), version, s.t(s.now()), tenant, id)
	if err = eventUpdated(res, err); errors.Is(err, work.ErrLeaseLost) {
		return work.ErrVersionConflict
	}
	return err
}

func (s *Store) lockClaim(ctx context.Context, tx *sql.Tx, rec eventing.Record) error {
	guard, args := s.eventGuard(rec)
	var version, digest ns
	err := tx.QueryRowContext(ctx, s.q(`SELECT routing_version,canonical_digest FROM event_inbox WHERE `+guard+s.forUpdate()), args...).Scan(&version, &digest)
	if errors.Is(err, sql.ErrNoRows) {
		return work.ErrLeaseLost
	}
	if err != nil {
		return err
	}
	if version.S() != rec.RoutingVersion || digest.S() != rec.CanonicalDigest {
		return work.ErrLeaseLost
	}
	return nil
}

type eventTransaction struct {
	storm *eventing.Storm
	tx    *sql.Tx
	wakes []eventing.WakeReceipt
}

type EventRoute func(*Store) (eventing.Decision, string, error)

func (s *Store) CompleteEvent(ctx context.Context, rec eventing.Record, route EventRoute) error {
	if rec.LeaseEpoch <= 0 || rec.LeaseOwner == "" || route == nil {
		return work.ErrLeaseLost
	}
	for range 4 {
		err := s.tx(ctx, func(tx *sql.Tx) error {
			if err := s.lockClaim(ctx, tx, rec); err != nil {
				return err
			}
			scoped := *s
			scoped.snapshot, scoped.eventTx, scoped.ownsDB = tx, &eventTransaction{tx: tx}, false
			d, state, err := route(&scoped)
			if err != nil {
				return err
			}
			if d.InboxID != rec.InboxID || d.TenantID != rec.Envelope.TenantID || d.Decision == "" {
				return eventing.ErrInvalid
			}
			d.Storm = scoped.eventTx.storm
			d.Wakes = scoped.eventTx.wakes
			guard, args := s.eventGuard(rec)
			return s.finishEvent(ctx, tx, d, state, guard, args)
		})
		if !errors.Is(err, errRetryCreate) && !isUnique(err, "") {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	return fmt.Errorf("event routing retries exhausted: %w", work.ErrVersionConflict)
}

func (s *Store) finishEvent(ctx context.Context, tx *sql.Tx, d eventing.Decision, state, guard string, args []any) error {
	if state != eventing.StateProcessed && state != eventing.StateIgnored {
		return eventing.ErrInvalid
	}
	if d.At.IsZero() {
		d.At = s.now()
	}
	res, err := tx.ExecContext(ctx, s.q(`INSERT INTO event_correlation_decisions (tenant_id, inbox_id, rule_name, rule_version,
 decision, work_id, detail, created_at) VALUES (?,?,?,?,?,?,?,?)
 ON CONFLICT (tenant_id, inbox_id) DO UPDATE SET rule_name=excluded.rule_name, rule_version=excluded.rule_version,
 decision=excluded.decision, work_id=excluded.work_id, detail=excluded.detail, created_at=excluded.created_at`),
		d.TenantID, d.InboxID, nullStr(d.RuleName), nullStr(d.RuleVersion), d.Decision, nullStr(d.WorkID), js(d), s.t(d.At))
	if err = eventUpdated(res, err); err != nil {
		return err
	}
	return eventUpdated(tx.ExecContext(ctx, s.q(`UPDATE event_inbox SET processing_state=?,work_id=?,decision=?,last_error=NULL,
 lease_owner=NULL,lease_until=NULL,next_attempt_at=NULL,attempts=attempts+1,updated_at=? WHERE `+guard),
		append([]any{state, nullStr(d.WorkID), nullStr(d.Decision), s.t(d.At)}, args...)...))
}

func (s *Store) MarkEvent(ctx context.Context, tenant, id, state, workID, decision, errMsg string, maxAttempts int) error {
	if state == eventing.StateFailed {
		rec, ok, err := s.ClaimEvent(ctx, tenant, id, cpkit.NewID())
		if err != nil {
			return err
		}
		if !ok {
			return work.ErrLeaseLost
		}
		return s.FailEvent(ctx, rec, maxAttempts, time.Second, errMsg)
	}
	d := eventing.Decision{TenantID: tenant, InboxID: id, Decision: decision, WorkID: workID, Basis: "none"}
	return s.tx(ctx, func(tx *sql.Tx) error {
		return s.finishEvent(ctx, tx, d, state, "tenant_id=? AND id=? AND lease_owner IS NULL AND "+inboxPending, []any{tenant, id})
	})
}

func (s *Store) AttachPrior(ctx context.Context, version string, req CorrelateRequest) error {
	if s.eventTx == nil {
		return eventing.ErrInvalid
	}
	return s.tx(ctx, func(tx *sql.Tx) error {
		const match = `tenant_id=? AND id=? AND processing_state='IGNORED' AND decision='no_open_work' AND work_id IS NULL`
		var rule ns
		err := tx.QueryRowContext(ctx, s.q("SELECT routing_version FROM event_inbox WHERE "+match+s.forUpdate()), req.TenantID, req.EventID).Scan(&rule)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if rule.Valid && rule.S() != version {
			return nil
		}
		var detail jb
		if err = tx.QueryRowContext(ctx, s.q("SELECT detail FROM event_correlation_decisions WHERE tenant_id=? AND inbox_id=?"), req.TenantID, req.EventID).Scan(&detail); err != nil {
			return err
		}
		var d eventing.Decision
		if err = json.Unmarshal(detail, &d); err != nil {
			return err
		}
		if d.GroupKey != req.GroupKey || d.RuleVersion != version {
			return nil
		}
		start := len(s.eventTx.wakes)
		w, decision, err := s.Correlate(ctx, req)
		if err != nil {
			return err
		}
		if decision != CorrAttached && decision != CorrThrottled {
			return work.ErrVersionConflict
		}
		d.Decision, d.WorkID, d.Basis, d.Reason, d.At = decision, w.ID, "deterministic", "attached within rule lookback", req.Now
		d.Wakes = s.eventTx.wakes[start:]
		s.eventTx.wakes = s.eventTx.wakes[:start]
		d.Candidates = []eventing.Candidate{{WorkID: w.ID, Relation: "same_group", Score: 1, Chosen: true, Reason: d.Reason}}
		return s.finishEvent(ctx, tx, d, eventing.StateProcessed, match, []any{req.TenantID, req.EventID})
	})
}

func (s *Store) ReplanFailedEvent(ctx context.Context, rec eventing.Record, version string) error {
	return eventUpdated(s.db.ExecContext(ctx, s.q(`UPDATE event_inbox SET routing_version=?,next_attempt_at=NULL
 WHERE tenant_id=? AND id=? AND processing_state='FAILED' AND lease_owner IS NULL AND lease_epoch=?
 AND routing_version=? AND last_error='invalid_routing'`), version, rec.Envelope.TenantID, rec.InboxID, rec.LeaseEpoch, rec.RoutingVersion))
}
