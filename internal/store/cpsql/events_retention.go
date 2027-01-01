package cpsql

import (
	"context"
	"fmt"
	"time"
)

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
	batch := retentionLimit(r.Batch)
	if r.Record > 0 && r.Payload > r.Record {
		return out, fmt.Errorf("cpsql: payload retention %s exceeds record retention %s", r.Payload, r.Record)
	}
	const terminal = `processing_state IN ('PROCESSED','IGNORED','DEAD')`
	if r.Payload > 0 {
		strip := `envelope - 'payload', payload_snappy=NULL`
		if s.d != Postgres {
			strip = `json_remove(envelope, '$.payload')`
		}
		res, err := s.db.ExecContext(ctx, s.q(`UPDATE event_inbox SET envelope = `+strip+`, payload_purged_at = ?
			WHERE id IN (SELECT id FROM event_inbox WHERE `+terminal+` AND payload_purged_at IS NULL AND received_at < ?
			ORDER BY received_at, id LIMIT ?`+s.skipLocked()+`)`), s.t(now), s.t(now.Add(-r.Payload)), batch)
		if err != nil {
			return out, fmt.Errorf("strip inbox payloads: %w", err)
		}
		out.PayloadsStripped, err = res.RowsAffected()
		if err != nil {
			return out, fmt.Errorf("count stripped inbox payloads: %w", err)
		}
	}
	if r.Record > 0 {
		res, err := s.db.ExecContext(ctx, s.q(`DELETE FROM event_inbox WHERE id IN (SELECT id FROM event_inbox
			WHERE `+terminal+` AND received_at < ? ORDER BY received_at, id LIMIT ?`+s.skipLocked()+`)`), s.t(now.Add(-r.Record)), batch)
		if err != nil {
			return out, fmt.Errorf("delete inbox events: %w", err)
		}
		out.Deleted, err = res.RowsAffected()
		if err != nil {
			return out, fmt.Errorf("count deleted inbox events: %w", err)
		}
	}
	return out, nil
}

func retentionLimit(n int) int {
	if n <= 0 || n > 10000 {
		return 1000
	}
	return n
}

func (s *Store) PurgeCorrelations(ctx context.Context, before time.Time, limit int) (int64, error) {
	q := `DELETE FROM work_correlations WHERE (tenant_id, group_key) IN (
 SELECT tenant_id, group_key FROM work_correlations WHERE expires_at < ?
 ORDER BY expires_at, tenant_id, group_key LIMIT ?` + s.skipLocked() + `)`
	res, err := s.db.ExecContext(ctx, s.q(q), s.t(before), retentionLimit(limit))
	if err != nil {
		return 0, fmt.Errorf("purge expired correlations: %w", err)
	}
	return res.RowsAffected()
}
