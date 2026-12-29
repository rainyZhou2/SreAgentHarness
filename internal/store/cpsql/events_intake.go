package cpsql

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/eventing"
)

const InboxLease = 30 * time.Second

type EventAdmission struct {
	Owner          string
	RoutingVersion string
	Tenant, Source eventing.IntakeLimits
	Digest         string
	OffloadedBytes int
}

func (s *Store) InsertEvent(ctx context.Context, e eventing.Envelope, at time.Time) (eventing.Record, bool, error) {
	return s.AdmitEvent(ctx, e, at, EventAdmission{})
}

func (s *Store) GetEventByKey(ctx context.Context, tenant, source, id string) (eventing.Record, error) {
	return s.getEventBy(ctx, `tenant_id=? AND source=? AND external_event_id=?`, tenant, source, id)
}

func (s *Store) AdmitEvent(ctx context.Context, e eventing.Envelope, at time.Time, opts EventAdmission) (eventing.Record, bool, error) {
	at = workTimestamp(at)
	e.ReceivedAt = at
	if opts.Digest == "" {
		digest, err := e.CanonicalDigest()
		if err != nil {
			return eventing.Record{}, false, err
		}
		opts.Digest = digest
	}
	body, err := json.Marshal(e)
	if err != nil {
		return eventing.Record{}, false, err
	}
	var rec eventing.Record
	var fresh bool
	err = s.tx(ctx, func(tx *sql.Tx) error {
		for _, scope := range []struct {
			source string
			limits eventing.IntakeLimits
		}{{"", opts.Tenant}, {e.Source, opts.Source}} {
			if err := s.intakeSlot(ctx, tx, e.TenantID, scope.source, scope.limits.MaxConcurrent); err != nil {
				return err
			}
		}
		epoch := 0
		var until any
		if opts.Owner != "" {
			epoch = 1
			until = s.t(s.now().Add(InboxLease))
			if s.d == Postgres {
				until = InboxLease.Microseconds()
			}
		}
		deadline := "?"
		if s.d == Postgres {
			deadline = "clock_timestamp() + ?::bigint * interval '1 microsecond'"
		}
		var err error
		rec, err = scanInbox(tx.QueryRowContext(ctx, s.q(`INSERT INTO event_inbox (id,tenant_id,source,external_event_id,event_type,
  subject_ref,correlation_id,dedup_key,envelope,payload_ref,payload_hash,occurred_at,observed_at,received_at,
  processing_state,attempts,updated_at,canonical_digest,routing_version,lease_owner,lease_epoch,lease_until)
  VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,'NEW',0,?,?,?,?,?,`+deadline+`) ON CONFLICT(tenant_id,source,external_event_id) DO NOTHING
  RETURNING `+inboxCols), cpkit.NewID(), e.TenantID, e.Source, e.ID, e.Type, e.SubjectRef, nullStr(e.CorrelationID), nullStr(e.DedupKey), string(body),
			nullStr(e.PayloadRef), nullStr(e.PayloadHash), s.t(e.OccurredAt), s.t(e.ObservedAt), s.t(at), s.t(at), opts.Digest, nullStr(opts.RoutingVersion), nullStr(opts.Owner), epoch, until))
		fresh = err == nil
		if errors.Is(err, sql.ErrNoRows) {
			rec, err = scanInbox(tx.QueryRowContext(ctx, s.q(`SELECT `+inboxCols+` FROM event_inbox WHERE tenant_id=? AND source=? AND external_event_id=?`+s.forUpdate()), e.TenantID, e.Source, e.ID))
			if err != nil {
				return err
			}
			if rec.CanonicalDigest == "" {
				if rec.PurgedAt != nil {
					return eventing.ErrConflict
				}
				digest, err := rec.Envelope.CanonicalDigest()
				if err != nil {
					return err
				}
				if digest != opts.Digest {
					return eventing.ErrConflict
				}
				if _, err = tx.ExecContext(ctx, s.q("UPDATE event_inbox SET canonical_digest=? WHERE tenant_id=? AND id=?"), digest, e.TenantID, rec.InboxID); err != nil {
					return err
				}
				rec.CanonicalDigest = digest
			}
			if rec.CanonicalDigest != opts.Digest {
				return eventing.ErrConflict
			}
			// An admission retry can see its own committed insert after a lost acknowledgement.
			if opts.Owner != "" && rec.LeaseOwner == opts.Owner && rec.LeaseEpoch == 1 {
				err = eventUpdated(tx.ExecContext(ctx, s.q(`UPDATE event_inbox SET lease_owner=NULL,lease_until=NULL
 WHERE tenant_id=? AND id=? AND lease_owner=? AND lease_epoch=1 AND processing_state='NEW'`), e.TenantID, rec.InboxID, opts.Owner))
				if err != nil {
					return err
				}
				rec.LeaseOwner, rec.LeaseUntil = "", nil
			}
			return nil
		}
		if err != nil {
			return err
		}
		size := int64(len(body) + opts.OffloadedBytes)
		if err := s.chargeIntake(ctx, tx, e.TenantID, "", opts.Tenant, size); err != nil {
			return err
		}
		return s.chargeIntake(ctx, tx, e.TenantID, e.Source, opts.Source, size)
	})
	if err != nil {
		return eventing.Record{}, false, err
	}
	return rec, fresh, nil
}

// SQLite has one writer. PostgreSQL slots expire with the inserting transaction, including a lost connection.
func (s *Store) intakeSlot(ctx context.Context, tx *sql.Tx, tenant, source string, limit int) error {
	if limit == 0 || s.d != Postgres {
		return nil
	}
	var slot int
	err := tx.QueryRowContext(ctx, `SELECT n FROM generate_series(1,$2::integer) n
 WHERE pg_try_advisory_xact_lock(hashtextextended($1,n::bigint)) LIMIT 1`, "inbox/"+cpkit.MustHash([2]string{tenant, source}), limit).Scan(&slot)
	if errors.Is(err, sql.ErrNoRows) {
		return eventing.ErrOverloaded
	}
	return err
}

func (s *Store) chargeIntake(ctx context.Context, tx *sql.Tx, tenant, source string, l eventing.IntakeLimits, size int64) error {
	if l.PerSecond == 0 && l.BytesPerSecond == 0 && l.MaxPending == 0 {
		return nil
	}
	clock := "?"
	args := []any{tenant, source}
	if s.d == Postgres {
		clock = "date_trunc('second', clock_timestamp())"
	} else {
		args = append(args, s.t(s.now().Truncate(time.Second)))
	}
	var events, bytes int64
	err := tx.QueryRowContext(ctx, s.q(`INSERT INTO event_intake_windows(tenant_id,source,window_start,events,bytes)
 VALUES(?,?,`+clock+`,1,?) ON CONFLICT(tenant_id,source) DO UPDATE SET
 events=CASE WHEN excluded.window_start > event_intake_windows.window_start THEN 1 ELSE event_intake_windows.events+1 END,
 bytes=CASE WHEN excluded.window_start > event_intake_windows.window_start THEN excluded.bytes ELSE event_intake_windows.bytes+excluded.bytes END,
 window_start=CASE WHEN excluded.window_start > event_intake_windows.window_start THEN excluded.window_start ELSE event_intake_windows.window_start END
 RETURNING events,bytes`), append(args, size)...).Scan(&events, &bytes)
	if err != nil {
		return err
	}
	if l.PerSecond > 0 && events > int64(l.PerSecond) || l.BytesPerSecond > 0 && bytes > l.BytesPerSecond {
		return eventing.ErrOverloaded
	}
	if l.MaxPending > 0 {
		q := `SELECT EXISTS(SELECT 1 FROM event_inbox WHERE tenant_id=? AND processing_state IN ('NEW','FAILED')`
		args = []any{tenant}
		if source != "" {
			q += " AND source=?"
			args = append(args, source)
		}
		var full bool
		if err := tx.QueryRowContext(ctx, s.q(q+" LIMIT 1 OFFSET ?)"), append(args, l.MaxPending)...).Scan(&full); err != nil {
			return err
		}
		if full {
			return eventing.ErrOverloaded
		}
	}
	return nil
}
