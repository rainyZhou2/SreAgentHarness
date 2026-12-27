package localstore

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/memory"
	contracts "go-sre-harness/internal/store"
)

type pageCursor struct {
	Seq   int64
	Key   string
	ID    string
	Scope [32]byte
}

func parseCursor(raw string, timeline bool, filters ...any) (pageCursor, error) {
	data, err := json.Marshal(filters)
	if err != nil {
		return pageCursor{}, err
	}
	scope := sha256.Sum256(data)
	if raw == "" {
		return pageCursor{Scope: scope}, nil
	}
	var c pageCursor
	if len(raw) > 2048 || !strings.HasPrefix(raw, "v1.") {
		return c, contracts.ErrPageCursor
	}
	data, err = base64.RawURLEncoding.Strict().DecodeString(raw[3:])
	if err != nil || json.Unmarshal(data, &c) != nil || c.Scope != scope || c.ID == "" {
		return c, contracts.ErrPageCursor
	}
	if c.Seq > 0 && c.Key == "" && timeline {
		return c, nil
	}
	if _, err := time.Parse(sqliteTimestamp, c.Key); err != nil || c.Seq != 0 || timeline {
		return c, contracts.ErrPageCursor
	}
	return c, nil
}

func (c pageCursor) next(at time.Time, id string) string {
	c.Key = at.UTC().Format(sqliteTimestamp)
	return c.encode(id)
}

func (c pageCursor) encode(id string) string {
	c.ID = id
	data, _ := json.Marshal(c)
	return "v1." + base64.RawURLEncoding.EncodeToString(data)
}

func (s *Store) ListRunsPage(ctx context.Context, tenant string, status domain.RunStatus, limit int, user *string, cursor string) ([]domain.Run, string, error) {
	c, err := parseCursor(cursor, false, "runs", tenant, status, user)
	if err != nil {
		return nil, "", err
	}
	if limit <= 0 || limit > 1000 {
		limit = 1000
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	query := `SELECT data FROM objects WHERE kind='run' AND json_extract(data,'$.tenant_id')=?`
	args := []any{tenant}
	if c.ID != "" {
		query += ` AND (` + runSortKey + `)<?`
		args = append(args, c.Key+"\x01"+c.ID)
	}
	if status != "" {
		query += ` AND json_extract(data,'$.status')=?`
		args = append(args, status)
	}
	var out []domain.Run
	err = visitObjects(ctx, s.db, query+" ORDER BY "+runSortKey+" DESC", func(r domain.Run) bool {
		if user != nil && !domain.SharedInitiator(r.InitiatorType) && (r.InitiatorID == nil || *r.InitiatorID != *user) {
			return true
		}
		out = append(out, r)
		return len(out) <= limit
	}, args...)
	if err != nil {
		return nil, "", err
	}
	if len(out) > limit {
		last := out[limit-1]
		return out[:limit], c.next(last.CreatedAt, last.ID), nil
	}
	return out, "", nil
}

func (s *Store) ListMemoriesPage(ctx context.Context, tenant string, f contracts.MemoryFilter, cursor string) ([]memory.Memory, string, error) {
	access, _ := memory.AccessFrom(ctx)
	subjects := slices.Clone(access.Subjects)
	slices.Sort(subjects)
	q := strings.ToLower(strings.TrimSpace(f.Query))
	c, err := parseCursor(cursor, false, "memory", tenant, subjects, f.Status, f.Scope, f.ScopeID, q)
	if err != nil {
		return nil, "", err
	}
	if f.Limit <= 0 || f.Limit > 500 {
		f.Limit = 100
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	query := "SELECT k.id FROM memory_keys k WHERE k.tenant=?"
	args := []any{tenant}
	if q != "" {
		query = memoryMatches
		args = []any{matchTerms([]string{q}), tenant}
	}
	if c.ID != "" {
		query += " AND (k.updated,k.id)<(?,?)"
		args = append(args, c.Key, c.ID)
	}
	var out []memory.Memory
	err = s.visitMemories(ctx, query+" ORDER BY k.updated DESC,k.id DESC", func(rec memoryRec) bool {
		m := rec.Mem
		if m.TenantID != tenant || !memory.AuthorizeRead(access, m, rec.ACL) || f.Status != "" && f.Status != m.Status || f.Scope != "" && f.Scope != m.Scope || f.ScopeID != "" && f.ScopeID != m.ScopeID {
			return true
		}
		if q != "" && !strings.Contains(strings.ToLower(memoryText(m)), q) {
			return true
		}
		out = append(out, m)
		return len(out) <= f.Limit
	}, args...)
	if err != nil {
		return nil, "", err
	}
	if len(out) > f.Limit {
		last := out[f.Limit-1]
		return out[:f.Limit], c.next(last.UpdatedAt, last.ID), nil
	}
	return out, "", nil
}

// Unary + removes TEXT affinity on session IDs so SQLite can seek the turn_session expression index.
func migratePages(ctx context.Context, tx *sql.Tx, _ string) error {
	_, err := tx.ExecContext(ctx, `
 DROP INDEX IF EXISTS runs_by_tenant;
 CREATE INDEX runs_by_tenant ON objects(json_extract(data,'$.tenant_id'),`+runSortKey+` DESC) WHERE kind='run';
 CREATE INDEX IF NOT EXISTS runs_by_status ON objects(json_extract(data,'$.tenant_id'),json_extract(data,'$.status'),`+runSortKey+` DESC) WHERE kind='run';
 CREATE TABLE IF NOT EXISTS session_activity(id TEXT PRIMARY KEY,tenant TEXT NOT NULL,updated TEXT NOT NULL);
 CREATE INDEX IF NOT EXISTS session_recent ON session_activity(tenant,updated DESC,id);
 INSERT OR REPLACE INTO session_activity
 SELECT s.id,json_extract(s.data,'$.tenant_id'),max(rtrim(json_extract(s.data,'$.created_at'),'Z'),coalesce((
 SELECT max(rtrim(json_extract(t.data,'$.created_at'),'Z')) FROM objects t
 WHERE t.kind='turn' AND json_extract(t.data,'$.session_id')=+s.id),'')) FROM objects s WHERE s.kind='session';
 CREATE TRIGGER IF NOT EXISTS session_started AFTER INSERT ON objects WHEN new.kind='session' BEGIN
 INSERT INTO session_activity VALUES(new.id,new.parent,max(rtrim(json_extract(new.data,'$.created_at'),'Z'),coalesce((
 SELECT max(rtrim(json_extract(data,'$.created_at'),'Z')) FROM objects WHERE kind='turn' AND json_extract(data,'$.session_id')=+new.id),'')));
 END;
 CREATE TRIGGER IF NOT EXISTS session_deleted AFTER DELETE ON objects WHEN old.kind='session' BEGIN
 DELETE FROM session_activity WHERE id=old.id;
 END;
 CREATE TRIGGER IF NOT EXISTS session_advanced AFTER INSERT ON objects WHEN new.kind='turn' BEGIN
 UPDATE session_activity SET updated=max(updated,rtrim(json_extract(new.data,'$.created_at'),'Z')) WHERE id=json_extract(new.data,'$.session_id');
 END;`)
	return err
}

func (s *Store) ListSessionsPage(ctx context.Context, tenant string, f contracts.SessionFilter, cursor string) ([]contracts.SessionSummary, string, error) {
	if f.Status == "" {
		f.Status = "ACTIVE"
	}
	if f.Limit <= 0 || f.Limit > 500 {
		f.Limit = 50
	}
	q := strings.ToLower(f.Query)
	c, err := parseCursor(cursor, false, "sessions", tenant, f.CreatedBy, f.Status, q)
	if err != nil {
		return nil, "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	query := "SELECT id,updated FROM session_activity WHERE tenant=?"
	args := []any{tenant}
	if c.ID != "" {
		query += " AND updated<=? AND (updated<? OR id>?)"
		args = append(args, c.Key, c.Key, c.ID)
	}
	rows, err := s.db.QueryContext(ctx, query+" ORDER BY updated DESC,id", args...)
	if err != nil {
		return nil, "", err
	}
	defer rows.Close()
	var out []contracts.SessionSummary
	var ids []string
	positions := map[string]int{}
	var next string
	for rows.Next() {
		var id, key string
		if err := rows.Scan(&id, &key); err != nil {
			return nil, "", err
		}
		sess, ok := s.sessions[id]
		if !ok || sess.TenantID != tenant {
			return nil, "", errors.New("invalid session activity index")
		}
		if sess.Status != f.Status || f.CreatedBy != "" && f.CreatedBy != sess.CreatedBy || q != "" && (sess.Title == nil || !strings.Contains(strings.ToLower(*sess.Title), q)) {
			continue
		}
		if len(out) == f.Limit {
			last := out[len(out)-1]
			next = c.next(last.LastActivityAt, last.ID)
			break
		}
		at, err := time.Parse(sqliteTimestamp, key)
		if err != nil {
			return nil, "", err
		}
		positions[id] = len(out)
		ids = append(ids, id)
		out = append(out, contracts.SessionSummary{Session: sess, LastActivityAt: at})
	}
	if err := errors.Join(rows.Close(), rows.Err()); err != nil || len(out) == 0 {
		return nil, "", err
	}
	data, err := json.Marshal(ids)
	if err != nil {
		return nil, "", err
	}
	err = visitObjects(ctx, s.db, `SELECT data FROM objects WHERE kind='turn' AND json_extract(data,'$.session_id') IN (SELECT value FROM json_each(?)) ORDER BY json_extract(data,'$.session_id'),seq,id`, func(t domain.Turn) bool {
		summary := &out[positions[t.SessionID]]
		summary.Turns++
		if t.Status == domain.TurnRunning || t.Status == domain.TurnQueued {
			summary.ActiveTurns++
		}
		if t.RunID != nil {
			summary.LatestRunID = *t.RunID
		}
		return true
	}, string(data))
	if err != nil {
		return nil, "", err
	}
	return out, next, nil
}
