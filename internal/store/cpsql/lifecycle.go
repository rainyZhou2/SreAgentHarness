package cpsql

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"go-sre-harness/internal/work"
)

type LifecycleCursor struct {
	WorkID    string
	UpdatedAt time.Time
}

// The recent-work index bounds recovery even when the tenant has years of history.
func (s *Store) PendingLifecycle(ctx context.Context, tenant string, templates []string, since time.Time, after LifecycleCursor, limit int) ([]LifecycleCursor, error) {
	if tenant == "" || len(templates) == 0 || len(templates) > 512 || since.IsZero() || limit < 1 || limit > 128 {
		return nil, work.ErrInvalid
	}
	q := `SELECT w.id,w.updated_at FROM agent_works w
 WHERE w.tenant_id=? AND w.updated_at>=?
 AND ((w.status='SUCCEEDED' AND w.kind='incident' AND w.closed_at>=?) OR (w.status='VERIFYING' AND w.kind='request'))
 AND w.template_id IN (` + placeholders(len(templates)) + `)
 AND (SELECT a.state='VERIFIED' AND a.generation=w.generation FROM work_actions a
  WHERE a.tenant_id=w.tenant_id AND a.work_id=w.id ORDER BY a.created_at DESC,a.id DESC LIMIT 1)
 AND NOT EXISTS (SELECT 1 FROM work_events e WHERE e.tenant_id=w.tenant_id AND e.work_id=w.id
  AND e.type='work.lifecycle.closed' AND e.correlation_key=CAST(w.generation AS TEXT))`
	args := append([]any{tenant, s.t(since), s.t(since)}, anys(templates)...)
	if after.WorkID != "" {
		q += " AND (w.updated_at,w.id)<(?,?)"
		args = append(args, s.t(after.UpdatedAt), after.WorkID)
	}
	rows, err := s.db.QueryContext(ctx, s.q(q+" ORDER BY w.updated_at DESC,w.id DESC LIMIT ?"), append(args, limit)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []LifecycleCursor
	for rows.Next() {
		var row LifecycleCursor
		var updated ts
		if err := rows.Scan(&row.WorkID, &updated); err != nil {
			return nil, err
		}
		row.UpdatedAt = updated.T
		out = append(out, row)
	}
	return out, rows.Err()
}

func (s *Store) LifecycleClosed(ctx context.Context, w work.Work) (bool, error) {
	return s.lifecycleClosed(ctx, s.db, w)
}

func (s *Store) lifecycleClosed(ctx context.Context, q queryReader, w work.Work) (bool, error) {
	var closed bool
	err := q.QueryRowContext(ctx, s.q(`SELECT EXISTS (SELECT 1 FROM work_events
 WHERE tenant_id=? AND work_id=? AND type='work.lifecycle.closed' AND correlation_key=?)`),
		w.TenantID, w.ID, strconv.Itoa(w.Generation)).Scan(&closed)
	return closed, err
}

type LifecycleCheckpoint struct {
	Seq     int64
	Payload json.RawMessage
	Closed  bool
	At, Now time.Time
}

const latestLifecycle = `SELECT event_seq,payload,type,occurred_at,correlation_key FROM work_events
 WHERE tenant_id=? AND work_id=? AND type IN ('work.lifecycle','work.lifecycle.closed')
 ORDER BY event_seq DESC LIMIT 1`

func (s *Store) LifecycleCheckpoint(ctx context.Context, tenant, workID string) (LifecycleCheckpoint, error) {
	var c LifecycleCheckpoint
	var at, now ts
	var kind ns
	var data jb
	q := `SELECT COALESCE(e.event_seq,0),e.payload,e.type,e.occurred_at,` + s.reviewClock() + `
 FROM (SELECT 1) x LEFT JOIN (` + latestLifecycle + `) e ON TRUE`
	err := s.db.QueryRowContext(ctx, s.q(q), tenant, workID).Scan(&c.Seq, &data, &kind, &at, &now)
	c.Payload, c.Closed, c.At, c.Now = json.RawMessage(data), kind.S() == "work.lifecycle.closed", at.T, now.T
	return c, err
}

// Serialize checkpoint ownership on the Work without taking its orchestrator
// lease or advancing its version. The event sequence fences late completions.
func (s *Store) AppendLifecycle(ctx context.Context, w work.Work, actionID, actor string, expected int64, payload json.RawMessage, closed bool) (int64, error) {
	if actor == "" || actionID == "" || len(payload) > 64<<10 || !json.Valid(payload) {
		return 0, work.ErrInvalid
	}
	var seq int64
	err := s.tx(ctx, func(tx *sql.Tx) error {
		live, err := s.lockWork(ctx, tx, w.TenantID, w.ID)
		if err != nil {
			return err
		}
		if live.Generation != w.Generation || live.Status != w.Status || live.Version != w.Version {
			return work.ErrVersionConflict
		}
		lineage, err := lockWorkAncestors(ctx, s, tx.QueryRowContext, live)
		if err != nil {
			return err
		}
		if err := checkWorkAuthority(ctx, s, tx.QueryRowContext, lineage, live.Generation); err != nil {
			return err
		}
		var prev int64
		var kind string
		var key ns
		generation := strconv.Itoa(live.Generation)
		err = tx.QueryRowContext(ctx, s.q("SELECT event_seq,type,correlation_key FROM ("+latestLifecycle+") e"), w.TenantID, w.ID).Scan(&prev, &kind, &key)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if prev != expected || kind == "work.lifecycle.closed" && key.S() == generation {
			return work.ErrVersionConflict
		}
		var latest string
		var now ts
		var valid bool
		err = tx.QueryRowContext(ctx, s.q("SELECT id,state='VERIFIED' AND generation=?,"+s.reviewClock()+" FROM work_actions WHERE tenant_id=? AND work_id=? ORDER BY created_at DESC,id DESC LIMIT 1"), w.Generation, w.TenantID, w.ID).Scan(&latest, &valid, &now)
		if errors.Is(err, sql.ErrNoRows) || err == nil && (!valid || latest != actionID) {
			return work.ErrVersionConflict
		}
		if err != nil {
			return err
		}
		kind = "work.lifecycle"
		if closed {
			kind = "work.lifecycle.closed"
		}
		event := work.NewEvent{Type: kind, CausationID: actionID, CorrelationKey: generation, Payload: payload}
		if err := s.appendEvents(ctx, tx, &live, "system", actor, now.T, []work.NewEvent{event}); err != nil {
			return err
		}
		seq = live.LastSeq
		return s.saveWorkCounters(ctx, tx, live)
	})
	return seq, err
}
