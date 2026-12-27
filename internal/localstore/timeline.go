package localstore

import (
	"context"
	"time"

	"go-sre-harness/internal/domain"
	contracts "go-sre-harness/internal/store"
)

func (s *Store) ListTurnsPage(ctx context.Context, tenant, session, branch string, limit int, cursor string) ([]domain.Turn, string, error) {
	c, err := contracts.ParsePageCursor(cursor, true, "turns", tenant, session, branch)
	if err != nil {
		return nil, "", err
	}
	if limit <= 0 || limit > 1000 {
		limit = 1000
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if sess, ok := s.sessions[session]; !ok || sess.TenantID != tenant {
		return nil, "", domain.ErrNotFound
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	query := `SELECT data FROM objects WHERE kind='turn' AND json_extract(data,'$.session_id')=? AND (seq,id)>(?,?)`
	args := []any{session, c.Seq, c.ID}
	if branch != "" {
		query += " AND parent=?"
		args = append(args, branch)
	}
	var out []domain.Turn
	err = visitObjects(ctx, s.db, query+" ORDER BY seq,id LIMIT ?", func(t domain.Turn) bool {
		out = append(out, t)
		return true
	}, append(args, limit+1)...)
	if err != nil {
		return nil, "", err
	}
	if len(out) > limit {
		last := out[limit-1]
		c.Seq = last.Seq
		return out[:limit], c.Encode(last.ID), nil
	}
	return out, "", nil
}

func (s *Store) ListIncidentEventsPage(ctx context.Context, tenant, incident string, upTo int64, limit int, cursor string) ([]contracts.IncidentEvent, string, error) {
	c, err := contracts.ParsePageCursor(cursor, true, "incident", tenant, incident, upTo)
	if err != nil {
		return nil, "", err
	}
	if limit <= 0 || limit > 1000 {
		limit = 1000
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	inc, ok := s.incidents[incident]
	if !ok || inc.TenantID != tenant {
		return nil, "", domain.ErrNotFound
	}
	if upTo == 0 {
		upTo = inc.MemoryVersion
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	var out []contracts.IncidentEvent
	err = visitObjects(ctx, s.db, `SELECT data FROM objects WHERE kind='incidentevent' AND parent=? AND seq>? AND seq<=? ORDER BY seq LIMIT ?`, func(e contracts.IncidentEvent) bool {
		out = append(out, e)
		return true
	}, incident, c.Seq, upTo, limit+1)
	if err != nil {
		return nil, "", err
	}
	if len(out) > limit {
		c.Seq = out[limit-1].Version
		return out[:limit], c.Encode(incident), nil
	}
	return out, "", nil
}

func (s *Store) ListExperiencesPage(ctx context.Context, tenant, run string, limit int, cursor string) ([]contracts.ExperienceView, string, error) {
	c, err := contracts.ParsePageCursor(cursor, false, "experiences", tenant, run)
	if err != nil {
		return nil, "", err
	}
	if limit <= 0 || limit > 200 {
		limit = 200
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	const date = `rtrim(json_extract(data,'$.view.created_at'),'Z')`
	query := `SELECT data FROM objects WHERE kind='experience' AND parent=?`
	args := []any{tenant}
	if run != "" {
		query += " AND id=?"
		args = append(args, tenant+"/"+run)
	}
	if c.ID != "" {
		query += " AND " + date + "<=? AND (" + date + "<? OR id>?)"
		args = append(args, c.Key, c.Key, c.ID)
	}
	var out []contracts.ExperienceView
	err = visitObjects(ctx, s.db, query+" ORDER BY "+date+" DESC,id LIMIT ?", func(rec struct {
		View contracts.ExperienceView `json:"view"`
	}) bool {
		out = append(out, rec.View)
		return true
	}, append(args, limit+1)...)
	if err != nil {
		return nil, "", err
	}
	if len(out) > limit {
		last := out[limit-1]
		return out[:limit], c.Next(last.CreatedAt, tenant+"/"+last.RunID), nil
	}
	return out, "", nil
}
