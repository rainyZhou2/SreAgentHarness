package cpsql

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/eventing"
	"go-sre-harness/internal/work"
)

const inboxCols = `id, envelope, processing_state, attempts, last_error, work_id, decision, received_at, updated_at,
 lease_owner, lease_epoch, lease_until, next_attempt_at, canonical_digest, routing_version, payload_purged_at`

func scanInbox(r rowScanner) (eventing.Record, error) {
	rec, _, err := scanInboxSize(r)
	return rec, err
}

func scanInboxSize(r rowScanner) (eventing.Record, int, error) {
	var rec eventing.Record
	var env jb
	var lastErr, workID, decision ns
	var recv, upd, until, next, purged ts
	var owner, digest, version ns
	if err := r.Scan(&rec.InboxID, &env, &rec.State, &rec.Attempts, &lastErr, &workID, &decision, &recv, &upd, &owner, &rec.LeaseEpoch, &until, &next, &digest, &version, &purged); err != nil {
		return rec, 0, err
	}
	if err := json.Unmarshal(env, &rec.Envelope); err != nil {
		return rec, 0, err
	}
	rec.LastError, rec.WorkID, rec.Decision = lastErr.S(), workID.S(), decision.S()
	rec.ReceivedAt, rec.UpdatedAt = recv.T, upd.T
	rec.LeaseOwner, rec.LeaseUntil, rec.NextAttemptAt = owner.S(), until.ptr(), next.ptr()
	rec.CanonicalDigest, rec.RoutingVersion, rec.PurgedAt = digest.S(), version.S(), purged.ptr()
	return rec, len(env), nil
}

func (s *Store) getEventBy(ctx context.Context, where string, args ...any) (eventing.Record, error) {
	rec, err := scanInbox(s.db.QueryRowContext(ctx, s.q(`SELECT `+inboxCols+` FROM event_inbox WHERE `+where), args...))
	if errors.Is(err, sql.ErrNoRows) {
		return rec, work.ErrNotFound
	}
	return rec, err
}

// Keep tenant scope as a filter. A cached tenant-prefix scan can traverse
// the full tenant history before PostgreSQL refreshes its statistics.
func (s *Store) inboxIdentity() string {
	if s.d == Postgres {
		return "tenant_id IS NOT DISTINCT FROM ? AND id=?"
	}
	return "tenant_id=? AND id=?"
}

// GetEvent reads an inbox record by inbox id.
func (s *Store) GetEvent(ctx context.Context, tenantID, inboxID string) (eventing.Record, error) {
	if !cpkit.ValidID(inboxID) {
		return eventing.Record{}, work.ErrNotFound
	}
	return s.getEventBy(ctx, s.inboxIdentity(), tenantID, inboxID)
}

// EventFilter selects inbox records.
type EventFilter struct {
	TenantID string
	WorkID   string
	Subject  string
	Type     string
	State    string
	// SourcePrefix selects sources starting with it (e.g. "trigger:").
	SourcePrefix string
	// Since/Until bound the occurrence time (zero = open).
	Since, Until time.Time
	Limit        int
}

// ListEvents lists inbox records newest first.
func (s *Store) ListEvents(ctx context.Context, f EventFilter) ([]eventing.Record, error) {
	if f.Limit <= 0 {
		f.Limit = 100
	}
	if f.Limit > 5000 {
		f.Limit = 5000
	}
	q := `SELECT ` + inboxCols + ` FROM event_inbox WHERE tenant_id=?`
	args := []any{f.TenantID}
	if f.WorkID != "" {
		if !cpkit.ValidID(f.WorkID) {
			return nil, nil
		}
		q += ` AND work_id=?`
		args = append(args, f.WorkID)
	}
	if f.Subject != "" {
		q += ` AND subject_ref=?`
		args = append(args, f.Subject)
	}
	if f.Type != "" {
		q += ` AND event_type=?`
		args = append(args, f.Type)
	}
	if f.State != "" {
		q += ` AND processing_state=?`
		args = append(args, f.State)
	}
	if f.SourcePrefix != "" {
		// substr comparison: exact and collation-independent on both dialects.
		q += ` AND substr(source, 1, ?) = ?`
		args = append(args, len([]rune(f.SourcePrefix)), f.SourcePrefix)
	}
	if !f.Since.IsZero() {
		q += ` AND occurred_at >= ?`
		args = append(args, s.t(f.Since))
	}
	if !f.Until.IsZero() {
		q += ` AND occurred_at <= ?`
		args = append(args, s.t(f.Until))
	}
	args = append(args, f.Limit)
	rows, err := s.reader().QueryContext(ctx, s.q(q+` ORDER BY received_at DESC, id DESC LIMIT ?`), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []eventing.Record
	for rows.Next() {
		r, err := scanInbox(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// CountEvents counts processed-or-pending events of a type for a subject
// in [since, until] by occurrence time (outcome.EventSource).
func (s *Store) CountEvents(ctx context.Context, tenantID, eventType, subjectRef string, since, until time.Time) (int, error) {
	q := `SELECT count(*) FROM event_inbox WHERE tenant_id=? AND event_type=? AND occurred_at >= ? AND occurred_at <= ?`
	args := []any{tenantID, eventType, s.t(since), s.t(until)}
	if subjectRef != "" {
		q += ` AND subject_ref=?`
		args = append(args, subjectRef)
	}
	var n int
	err := s.db.QueryRowContext(ctx, s.q(q), args...).Scan(&n)
	return n, err
}

// Correlation decisions.
const (
	CorrCreated  = "created"
	CorrAttached = "attached"
	CorrNoWork   = "no_open_work"
	// CorrThrottled: attached past the Work's max_event_rate.
	CorrThrottled = "attached_throttled"
	// CorrSuppressedRetry: repeat firing delivery of an episode whose Work already closed.
	CorrSuppressedRetry = "suppressed_retry"
)

// CorrelateRequest asks for the Work of a correlation group.
type CorrelateRequest struct {
	Sample   *eventing.StormSample
	Ordered  bool
	TenantID string
	GroupKey string
	Rule     string
	Window   time.Duration
	Now      time.Time
	// Create, when set, creates a Work if the group has no open one.
	Create *work.NewWork
	// SameEpisodeOpenedAt, when set on a repeat firing notification of an
	// already-active episode, prevents spawning a duplicate Work if the
	// group's prior Work closed after this episode opened.
	SameEpisodeOpenedAt *time.Time
	// EventID is recorded on the Work timeline when attaching.
	EventID        string
	CorrelationID  string
	CorrelationKey string
	Payload        any
}

// Correlate attaches an event to the open Work of its group or creates one,
// atomically: concurrent deliveries of one group converge on one Work (T05).
// A group whose Work closed, or whose window lapsed, starts a new Work.
func (s *Store) Correlate(ctx context.Context, req CorrelateRequest) (work.Work, string, error) {
	for range 4 {
		w, decisions, err := s.correlateOnce(ctx, []CorrelateRequest{req})
		if !errors.Is(err, errRetryCreate) || s.eventTx != nil {
			return w, decisions[0], err
		}
	}
	return work.Work{}, "", work.ErrVersionConflict
}

func (s *Store) correlateOnce(ctx context.Context, requests []CorrelateRequest) (work.Work, []string, error) {
	req := requests[0]
	requested := req.Now
	if requested.IsZero() {
		requested = s.now()
	}
	var out work.Work
	decisions := make([]string, len(requests))
	err := s.tx(ctx, func(tx *sql.Tx) error {
		now := requested
		clear(decisions)
		var workID string
		var exp, lastSeen ts
		var rawStorm jb
		err := tx.QueryRowContext(ctx, s.q(`SELECT work_id, expires_at, last_seen, storm FROM work_correlations WHERE tenant_id=? AND group_key=?`+s.forUpdate()),
			req.TenantID, req.GroupKey).Scan(&workID, &exp, &lastSeen, &rawStorm)
		existing := err == nil
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if existing && exp.T.After(now) {
			expires := now.Add(req.Window)
			// Requests can take the group lock in a different order than their clocks.
			if now.Before(lastSeen.T) {
				now, expires = lastSeen.T, exp.T
			}
			w, err := s.lockWork(ctx, tx, req.TenantID, workID)
			if err != nil {
				return err
			}
			if !w.Status.Terminal() {
				var storm *eventing.Storm
				ordered := req.Ordered
				if req.Sample != nil {
					if !ordered && len(rawStorm) > 0 {
						if err := json.Unmarshal(rawStorm, &storm); err != nil {
							return err
						}
					}
					storm, ordered = req.Sample.Merge(storm)
					if s.eventTx != nil {
						s.eventTx.storm = storm
					}
				}
				if err := s.attachGroup(ctx, tx, &w, now, requests, decisions, ordered); err != nil {
					return err
				}
				if err := eventUpdated(tx.ExecContext(ctx, s.q(`UPDATE work_correlations SET hits=hits+?, last_seen=?, expires_at=?,storm=?
					WHERE tenant_id=? AND group_key=?`), len(requests), s.t(now), s.t(expires), js(storm), req.TenantID, req.GroupKey)); err != nil {
					return err
				}
				out = w
				return nil
			}
			closedAt := w.UpdatedAt
			if w.ClosedAt != nil {
				closedAt = *w.ClosedAt
			}
			if req.SameEpisodeOpenedAt != nil && !req.SameEpisodeOpenedAt.After(closedAt) {
				if _, err := tx.ExecContext(ctx, s.q(`UPDATE work_correlations SET hits=hits+1, last_seen=?
					WHERE tenant_id=? AND group_key=?`), s.t(now), req.TenantID, req.GroupKey); err != nil {
					return err
				}
				out, decisions[0] = w, CorrSuppressedRetry
				return nil
			}
		}
		if req.Create == nil {
			for i := range decisions {
				decisions[i] = CorrNoWork
			}
			return nil
		}
		n := *req.Create
		n.TenantID = req.TenantID
		n.Now = now
		if n.IdempotencyKey == "" {
			n.IdempotencyKey = "corr:" + req.GroupKey + ":" + now.Format("20060102T150405.000000")
		}
		w, err := s.createWorkTx(ctx, tx, n)
		if err != nil {
			return err
		}
		var initial *eventing.Storm
		if req.Sample != nil {
			initial, _ = req.Sample.Merge(nil)
			if s.eventTx != nil {
				s.eventTx.storm = initial
			}
		}
		var result sql.Result
		if existing {
			result, err = tx.ExecContext(ctx, s.q(`UPDATE work_correlations SET storm=?,work_id=?, rule=?, hits=?, first_seen=?, last_seen=?,
				expires_at=? WHERE tenant_id=? AND group_key=?`), js(initial), w.ID, req.Rule, len(requests), s.t(now), s.t(now), s.t(now.Add(req.Window)),
				req.TenantID, req.GroupKey)
		} else {
			result, err = tx.ExecContext(ctx, s.q(`INSERT INTO work_correlations (tenant_id, group_key, work_id, rule, hits, first_seen,
				last_seen, expires_at,storm) VALUES (?,?,?,?,?,?,?,?,?)`), req.TenantID, req.GroupKey, w.ID, req.Rule, len(requests), s.t(now), s.t(now),
				s.t(now.Add(req.Window)), js(initial))
		}
		if isUnique(err, "") {
			return errRetryCreate // a concurrent delivery created the group; re-run attaches
		}
		if err := eventUpdated(result, err); err != nil {
			return err
		}
		out, decisions[0] = w, CorrCreated
		return s.attachGroup(ctx, tx, &out, now, requests[1:], decisions[1:], false)
	})
	return out, decisions, err
}

func (s *Store) attachGroup(ctx context.Context, tx *sql.Tx, w *work.Work, now time.Time, requests []CorrelateRequest, decisions []string, ordered bool) error {
	if len(requests) == 0 {
		return nil
	}
	attached, notified, err := s.recentAttachments(ctx, tx, *w, now.Add(-time.Minute))
	if err != nil {
		return err
	}
	window := eventing.AttachmentWindow{Limit: w.Template.Limits.EventRate(), Attached: attached, Notified: notified}
	var events []work.NewEvent
	wakes := 0
	for i, req := range requests {
		attach, notify := window.Next(ordered)
		decisions[i] = CorrThrottled
		if attach {
			decisions[i] = CorrAttached
			wakes++
			events = append(events, work.NewEvent{Type: "work.event_attached", CausationID: req.EventID,
				CorrelationID: req.CorrelationID, CorrelationKey: req.CorrelationKey, Payload: req.Payload})
		} else if notify {
			events = append(events, work.NewEvent{Type: "work.events_throttled", CausationID: req.EventID,
				Payload: map[string]any{"max_event_rate": window.Limit, "window": "1m"}})
		}
	}
	if len(events) == 0 {
		return nil
	}
	if err := s.appendEvents(ctx, tx, w, "system", "correlator", now, events); err != nil {
		return err
	}
	var wake any
	if wakes > 0 {
		wake = s.t(now)
		if err := s.enqueueWorkWakes(ctx, tx, w.TenantID, w.ID, now, wakes); err != nil {
			return err
		}
	}
	w.Version += int64(len(events))
	return eventUpdated(tx.ExecContext(ctx, s.q(`UPDATE agent_works SET last_event_seq=?, wake_at=coalesce(?, wake_at),
		version=?, updated_at=? WHERE tenant_id=? AND id=?`), w.LastSeq, wake, w.Version, s.t(now), w.TenantID, w.ID))
}

// createWorkTx creates a Work inside an existing transaction (no
// idempotent replay: callers own the key's uniqueness).
func (s *Store) createWorkTx(ctx context.Context, tx *sql.Tx, n work.NewWork) (work.Work, error) {
	if err := n.Prepare(); err != nil {
		return work.Work{}, err
	}
	now := workTimestamp(n.Now)
	w := work.Work{ID: cpkit.NewID(), TenantID: n.TenantID, Kind: n.Kind, Status: work.StatusNew, Title: n.Title,
		Goal: n.Goal, GoalHash: cpkit.MustHash(n.Goal), Template: n.Template, Generation: 1, Priority: n.Priority,
		Queue: n.ResolvedQueue(), OwnerActor: n.ActorID, SourceEvent: n.SourceEvent, Version: 1, CreatedAt: now, UpdatedAt: now, WakeAt: &now}
	if _, err := tx.ExecContext(ctx, s.q(`INSERT INTO agent_works (id, tenant_id, kind, status, title, goal, goal_hash,
		template, template_id, template_version, generation, stage, replans, runs_started, cost_micros, priority,
		owner_actor, source_event, version, last_event_seq, wake_at, create_idempotency_key, create_request_hash,
		created_at, updated_at, queue) VALUES (?,?,?,?,?,?,?,?,?,?,1,0,0,0,0,?,?,?,1,0,?,?,?,?,?,?)`),
		w.ID, w.TenantID, string(w.Kind), string(w.Status), w.Title, js(w.Goal), w.GoalHash, js(w.Template),
		w.Template.ID, w.Template.Version, w.Priority, nullStr(w.OwnerActor), nullStr(w.SourceEvent),
		s.t(now), n.IdempotencyKey, n.RequestHash(), s.t(now), s.t(now), string(w.Queue)); err != nil {
		if isUnique(err, "") {
			return w, errRetryCreate
		}
		return w, err
	}
	if w.IsImprovement() {
		if err := s.syncImprovementDeadline(ctx, tx, w); err != nil {
			return w, err
		}
	}
	if err := s.startDuty(ctx, tx, w, n.Signal); err != nil {
		return w, err
	}
	if err := s.insertGoal(ctx, tx, w, "created", n.ActorID, now); err != nil {
		return w, err
	}
	subjects := append([]work.SubjectLink(nil), n.Subjects...)
	for _, ref := range w.Goal.SubjectRefs {
		subjects = append(subjects, work.SubjectLink{Kind: "subject", ID: ref})
	}
	for _, sl := range subjects {
		if err := s.insertSubject(ctx, tx, w.TenantID, w.ID, sl, now); err != nil {
			return w, err
		}
	}
	payload := map[string]any{"kind": w.Kind, "title": w.Title, "goal_hash": w.GoalHash,
		"template": fmt.Sprintf("%s@%d", w.Template.ID, w.Template.Version), "subjects": w.Goal.SubjectRefs}
	causal, _ := work.CausalLinks(n.Subjects)
	if len(causal) == 2 {
		payload["caused_by"] = map[string]any{"incident_id": causal[0].ID, "action_id": causal[1].ID}
	}
	if err := s.appendEvents(ctx, tx, &w, n.ActorType, n.ActorID, now, []work.NewEvent{{Type: "work.created",
		CausationID: n.SourceEvent, CorrelationID: n.CorrelationID, CorrelationKey: n.CorrelationKey, Payload: payload}}); err != nil {
		return w, err
	}
	if err := s.saveWorkCounters(ctx, tx, w); err != nil {
		return w, err
	}
	return w, s.enqueueWorkWake(ctx, tx, w.TenantID, w.ID, now)
}

// PurgeCorrelations deletes expired correlation groups.
// InboxRetention bounds how long event_inbox keeps terminal events (RFC
// §17.4). NEW and FAILED events are never purged.
type InboxRetention struct {
	// Payload strips the raw payload of terminal events older than this
	// (the envelope, decision and hash stay for audit). 0 disables.
	Payload time.Duration
	// Record deletes terminal events older than this. 0 disables.
	Record time.Duration
	// Batch bounds the rows touched per statement (default 1000).
	Batch int
}

// PurgeResult counts what a retention pass did.
type PurgeResult struct {
	PayloadsStripped int64
	Deleted          int64
}

// PurgeEvents applies the inbox retention once, in bounded batches so a
// large backlog never holds long locks. Payloads are stripped first; rows
// are deleted only after the longer record retention.
func (s *Store) PurgeEvents(ctx context.Context, now time.Time, r InboxRetention) (PurgeResult, error) {
	var out PurgeResult
	batch := r.Batch
	if batch <= 0 || batch > 10000 {
		batch = 1000
	}
	if r.Record > 0 && r.Payload > r.Record {
		return out, fmt.Errorf("cpsql: payload retention %s exceeds record retention %s", r.Payload, r.Record)
	}
	const terminal = `processing_state IN ('PROCESSED','IGNORED','DEAD')`
	if r.Payload > 0 {
		strip := `envelope - 'payload'`
		if s.d != Postgres {
			strip = `json_remove(envelope, '$.payload')`
		}
		res, err := s.db.ExecContext(ctx, s.q(`UPDATE event_inbox SET envelope = `+strip+`, payload_purged_at = ?
			WHERE id IN (SELECT id FROM event_inbox WHERE `+terminal+` AND payload_purged_at IS NULL AND received_at < ?
			ORDER BY received_at LIMIT ?)`), s.t(now), s.t(now.Add(-r.Payload)), batch)
		if err != nil {
			return out, fmt.Errorf("strip inbox payloads: %w", err)
		}
		out.PayloadsStripped, _ = res.RowsAffected()
	}
	if r.Record > 0 {
		res, err := s.db.ExecContext(ctx, s.q(`DELETE FROM event_inbox WHERE id IN (SELECT id FROM event_inbox
			WHERE `+terminal+` AND received_at < ? ORDER BY received_at LIMIT ?)`), s.t(now.Add(-r.Record)), batch)
		if err != nil {
			return out, fmt.Errorf("delete inbox events: %w", err)
		}
		out.Deleted, _ = res.RowsAffected()
	}
	return out, nil
}

func (s *Store) PurgeCorrelations(ctx context.Context, before time.Time, limit int) (int64, error) {
	if limit <= 0 {
		limit = 1000
	}
	_ = limit
	res, err := s.db.ExecContext(ctx, s.q(`DELETE FROM work_correlations WHERE expires_at < ?`), s.t(before))
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// recentAttachments counts the Work's work.event_attached events since
// `since` and reports whether a work.events_throttled was recorded since
// then. It reads only the newest events, so a storm costs a bounded scan.
func (s *Store) recentAttachments(ctx context.Context, tx *sql.Tx, w work.Work, since time.Time) (int, bool, error) {
	var n int
	var throttled bool
	cutoff := s.t(since)
	err := tx.QueryRowContext(ctx, s.q(`SELECT
		(SELECT count(*) FROM (
			SELECT 1 FROM work_events WHERE tenant_id=? AND work_id=? AND type='work.event_attached'
				AND occurred_at>=? LIMIT ?
		) recent),
		EXISTS(SELECT 1 FROM work_events WHERE tenant_id=? AND work_id=? AND type='work.events_throttled'
			AND occurred_at>=?)`),
		w.TenantID, w.ID, cutoff, w.Template.Limits.EventRate(), w.TenantID, w.ID, cutoff).Scan(&n, &throttled)
	return n, throttled, err
}

// GetDecision reads the routing decision of an inbox record.
func (s *Store) GetDecision(ctx context.Context, tenantID, inboxID string) (eventing.Decision, bool, error) {
	var body jb
	err := s.db.QueryRowContext(ctx, s.q(`SELECT detail FROM event_correlation_decisions WHERE tenant_id=? AND inbox_id=?`),
		tenantID, inboxID).Scan(&body)
	if errors.Is(err, sql.ErrNoRows) {
		return eventing.Decision{}, false, nil
	}
	if err != nil {
		return eventing.Decision{}, false, err
	}
	var d eventing.Decision
	return d, true, json.Unmarshal(body, &d)
}

// NoteWork appends a timeline event to an open Work without waking it or
// changing its state (a related event, an annotation).
func (s *Store) NoteWork(ctx context.Context, tenantID, workID, typ, actorType, actorID string, payload any) error {
	now := s.now()
	return s.tx(ctx, func(tx *sql.Tx) error {
		w, err := s.lockWork(ctx, tx, tenantID, workID)
		if err != nil || w.Status.Terminal() {
			return err
		}
		if err := s.appendEvents(ctx, tx, &w, actorType, actorID, now, []work.NewEvent{{Type: typ, Payload: payload}}); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, s.q(`UPDATE agent_works SET last_event_seq=?, version=version+1, updated_at=? WHERE tenant_id=? AND id=?`),
			w.LastSeq, s.t(now), tenantID, workID)
		return err
	})
}
