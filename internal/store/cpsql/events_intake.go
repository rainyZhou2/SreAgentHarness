package cpsql

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/eventing"
)

const InboxLease = 30 * time.Second

type EventAdmission struct {
	Owner           string
	RoutingVersion  string
	Tenant, Source  eventing.IntakeLimits
	Digest          string
	OffloadedBytes  int
	CompressPayload bool
}

func (s *Store) InsertEvent(ctx context.Context, e eventing.Envelope, at time.Time) (eventing.Record, bool, error) {
	return s.AdmitEvent(ctx, e, at, EventAdmission{})
}

// A closed one-key range keeps the unique index ordered even before
// ANALYZE. A tenant/source prefix scan locks the same row much later.
const inboxKey = "tenant_id=? AND source=? AND external_event_id BETWEEN ? AND ? ORDER BY external_event_id LIMIT 1"

func (s *Store) GetEventByKey(ctx context.Context, tenant, source, id string) (eventing.Record, error) {
	return s.getEventBy(ctx, inboxKey, tenant, source, id, id)
}

type EventInput struct {
	Envelope eventing.Envelope
	Options  EventAdmission
}

func (s *Store) AdmitEvent(ctx context.Context, e eventing.Envelope, at time.Time, opts EventAdmission) (eventing.Record, bool, error) {
	items, err := s.AdmitEvents(ctx, []EventInput{{Envelope: e, Options: opts}}, at)
	if err != nil {
		return eventing.Record{}, false, err
	}
	return items[0].Record, items[0].Created, items[0].Err
}

const inboxInsert = `INSERT INTO event_inbox (id,tenant_id,source,external_event_id,event_type,
  subject_ref,correlation_id,dedup_key,envelope,payload_ref,payload_hash,occurred_at,observed_at,received_at,
  processing_state,attempts,updated_at,canonical_digest,routing_version,lease_owner,lease_epoch,lease_until`

type intakeRow struct {
	index            int
	input            EventInput
	id, body, digest string
	packed           []byte
	charge           int64
}

func (s *Store) prepareIntake(inputs []EventInput, at time.Time) ([]intakeRow, error) {
	if len(inputs) == 0 || len(inputs) > eventing.MaxBatch {
		return nil, eventing.ErrInvalid
	}
	scope, opts := inputs[0].Envelope, inputs[0].Options
	seen := make(map[string]bool, len(inputs))
	rows := make([]intakeRow, len(inputs))
	for i, input := range inputs {
		e, opt := input.Envelope, input.Options
		if e.TenantID != scope.TenantID || e.Source != scope.Source || opt.Tenant != opts.Tenant || opt.Source != opts.Source || opt.OffloadedBytes < 0 || opt.OffloadedBytes > eventing.MaxPayloadBytes || len(inputs) > 1 && opt.Owner != "" {
			return nil, eventing.ErrInvalid
		}
		e.ReceivedAt = at
		row := &rows[i]
		row.index, row.input, row.digest = i, input, opt.Digest
		if row.digest == "" {
			var err error
			row.digest, err = e.CanonicalDigest()
			if err != nil {
				return nil, err
			}
		}
		if seen[e.ID] {
			continue
		}
		body, err := json.Marshal(e)
		if err != nil {
			return nil, err
		}
		row.charge = int64(len(body) + opt.OffloadedBytes)
		if s.d == Postgres && opt.CompressPayload {
			row.packed = packPayload(e)
			if row.packed != nil {
				e.Payload = nil
				body, err = json.Marshal(e)
				if err != nil {
					return nil, err
				}
			}
		}
		seen[e.ID] = true
		row.id, row.body = cpkit.NewID(), string(body)
	}
	// Assign ordered IDs before taking conflicting keys in a common lock order.
	slices.SortStableFunc(rows, func(a, b intakeRow) int { return strings.Compare(a.input.Envelope.ID, b.input.Envelope.ID) })
	return rows, nil
}

func (s *Store) insertIntake(ctx context.Context, tx *sql.Tx, batch []intakeRow, at time.Time) (map[string]eventing.Record, error) {
	owner := batch[0].input.Options.Owner
	epoch := 0
	var until any
	if owner != "" {
		epoch = 1
		until = s.t(s.now().Add(InboxLease))
		if s.d == Postgres {
			until = InboxLease.Microseconds()
		}
	}
	columns, deadline := inboxInsert, "?"
	if s.d == Postgres {
		columns += ",payload_snappy"
		deadline = "clock_timestamp() + ?::bigint * interval '1 microsecond',?"
	}
	values := "(?,?,?,?,?,?,?,?,?,?,?,?,?,?,'NEW',0,?,?,?,?,?," + deadline + ")"
	args := make([]any, 0, 21*len(batch))
	count := 0
	for _, row := range batch {
		if row.id == "" {
			continue
		}
		e := row.input.Envelope
		args = append(args, row.id, e.TenantID, e.Source, e.ID, e.Type, e.SubjectRef, nullStr(e.CorrelationID), nullStr(e.DedupKey), row.body,
			nullStr(e.PayloadRef), nullStr(e.PayloadHash), s.t(e.OccurredAt), s.t(e.ObservedAt), s.t(at), s.t(at), row.digest, nullStr(row.input.Options.RoutingVersion), nullStr(owner), epoch, until)
		if s.d == Postgres {
			args = append(args, row.packed)
		}
		count++
	}
	query := columns + ") VALUES " + values + strings.Repeat(","+values, count-1) + ` ON CONFLICT(tenant_id,source,external_event_id) DO NOTHING RETURNING ` + s.inboxCols()
	rows, err := tx.QueryContext(ctx, s.q(query), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	records := make(map[string]eventing.Record, count)
	for rows.Next() {
		rec, err := scanInbox(rows)
		if err != nil {
			return nil, err
		}
		records[rec.Envelope.ID] = rec
	}
	return records, rows.Err()
}

func (s *Store) AdmitEvents(ctx context.Context, inputs []EventInput, at time.Time) ([]eventing.Admission, error) {
	at = workTimestamp(at)
	batch, err := s.prepareIntake(inputs, at)
	if err != nil {
		return nil, err
	}
	scope, opts := inputs[0].Envelope, inputs[0].Options
	results := make([]eventing.Admission, len(inputs))
	err = s.tx(ctx, func(tx *sql.Tx) error {
		if err := s.intakeSlot(ctx, tx, scope.TenantID, "", opts.Tenant.MaxConcurrent); err != nil {
			return err
		}
		if err := s.intakeSlot(ctx, tx, scope.TenantID, scope.Source, opts.Source.MaxConcurrent); err != nil {
			return err
		}
		records, err := s.insertIntake(ctx, tx, batch, at)
		if err != nil {
			return err
		}
		inserted := int64(len(records))
		if len(records) < len(batch) {
			if err := s.lockRedeliveries(ctx, tx, batch, records); err != nil {
				return err
			}
		}
		var bytes, count int64
		for _, row := range batch {
			e := row.input.Envelope
			rec, ok := records[e.ID]
			if !ok || rec.Envelope.TenantID != e.TenantID || rec.Envelope.Source != e.Source {
				return eventing.ErrInvalid
			}
			created := row.id != "" && rec.InboxID == row.id
			if created {
				if rec.CanonicalDigest != row.digest {
					return eventing.ErrInvalid
				}
				count++
				bytes += row.charge
			} else if row.id != "" && (opts.Owner != "" || rec.CanonicalDigest == "") {
				rec, err = s.restoreExisting(ctx, tx, rec, opts.Owner, row.digest)
				if err != nil {
					return err
				}
				records[e.ID] = rec
			}
			if row.digest != rec.CanonicalDigest {
				results[row.index] = eventing.Admission{Err: eventing.ErrConflict}
				continue
			}
			results[row.index] = eventing.Admission{Record: rec, Created: created}
		}
		if inserted != count {
			return eventing.ErrInvalid
		}
		if count == 0 {
			return nil
		}
		if err := s.chargeIntake(ctx, tx, scope.TenantID, "", opts.Tenant, count, bytes); err != nil {
			return err
		}
		return s.chargeIntake(ctx, tx, scope.TenantID, scope.Source, opts.Source, count, bytes)
	})
	if err != nil {
		return nil, err
	}
	return results, nil
}

func (s *Store) lockRedeliveries(ctx context.Context, tx *sql.Tx, batch []intakeRow, records map[string]eventing.Record) error {
	scope := batch[0].input.Envelope
	var args []any
	for _, row := range batch {
		id := row.input.Envelope.ID
		if _, ok := records[id]; !ok && row.id != "" {
			args = append(args, id)
		}
	}
	if len(args) == 0 {
		return nil
	}
	var q string
	switch {
	case len(args) == 1:
		q = "SELECT " + s.inboxCols() + " FROM event_inbox WHERE " + inboxKey + s.forUpdate()
		args = []any{scope.TenantID, scope.Source, args[0], args[0]}
	case s.d == Postgres:
		q = "SELECT matched.* FROM (VALUES (?)" + strings.Repeat(",(?)", len(args)-1) + `) AS retries(event_key)
 CROSS JOIN LATERAL (SELECT ` + s.inboxCols() + ` FROM event_inbox WHERE tenant_id=? AND source=?
 AND external_event_id BETWEEN retries.event_key AND retries.event_key ORDER BY external_event_id LIMIT 1 FOR UPDATE) AS matched`
		args = append(args, scope.TenantID, scope.Source)
	default:
		q = "SELECT " + s.inboxCols() + " FROM event_inbox WHERE external_event_id IN (?" + strings.Repeat(",?", len(args)-1) + ") AND tenant_id=? AND source=?"
		args = append(args, scope.TenantID, scope.Source)
	}
	rows, err := tx.QueryContext(ctx, s.q(q), args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		rec, err := scanInbox(rows)
		if err != nil {
			return err
		}
		if _, ok := records[rec.Envelope.ID]; ok {
			return eventing.ErrInvalid
		}
		records[rec.Envelope.ID] = rec
	}
	return rows.Err()
}

func (s *Store) restoreExisting(ctx context.Context, tx *sql.Tx, rec eventing.Record, owner, expected string) (eventing.Record, error) {
	e := rec.Envelope
	if rec.CanonicalDigest == "" && rec.PurgedAt == nil {
		digest, err := rec.Envelope.CanonicalDigest()
		if err != nil {
			return eventing.Record{}, err
		}
		rec.CanonicalDigest = digest
		if digest != expected {
			return rec, nil
		}
		if err = eventUpdated(tx.ExecContext(ctx, s.q("UPDATE event_inbox SET canonical_digest=? WHERE "+s.inboxIdentity()), digest, e.TenantID, rec.InboxID)); err != nil {
			return eventing.Record{}, err
		}
	}
	// An admission retry can see its own committed insert after a lost acknowledgement.
	if expected == rec.CanonicalDigest && owner != "" && rec.LeaseOwner == owner && rec.LeaseEpoch == 1 {
		err := eventUpdated(tx.ExecContext(ctx, s.q(`UPDATE event_inbox SET lease_owner=NULL,lease_until=NULL
 WHERE `+s.inboxIdentity()+` AND lease_owner=? AND lease_epoch=1 AND processing_state='NEW'`), e.TenantID, rec.InboxID, owner))
		if err != nil {
			return eventing.Record{}, err
		}
		rec.LeaseOwner, rec.LeaseUntil = "", nil
	}
	return rec, nil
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

func (s *Store) chargeIntake(ctx context.Context, tx *sql.Tx, tenant, source string, l eventing.IntakeLimits, count, size int64) error {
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
 VALUES(?,?,`+clock+`,?,?) ON CONFLICT(tenant_id,source) DO UPDATE SET
 events=CASE WHEN excluded.window_start > event_intake_windows.window_start THEN excluded.events ELSE event_intake_windows.events+excluded.events END,
 bytes=CASE WHEN excluded.window_start > event_intake_windows.window_start THEN excluded.bytes ELSE event_intake_windows.bytes+excluded.bytes END,
 window_start=CASE WHEN excluded.window_start > event_intake_windows.window_start THEN excluded.window_start ELSE event_intake_windows.window_start END
 RETURNING events,bytes`), append(args, count, size)...).Scan(&events, &bytes)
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
