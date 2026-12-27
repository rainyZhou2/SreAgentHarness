package localstore

import (
	"context"
	"sort"
	"time"

	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/reasoning"
)

type reasoningScoreRec struct {
	TenantID string             `json:"tenant_id"`
	Score    reasoning.RunScore `json:"score"`
}

func scoreKey(tenantID, runID string) string { return tenantID + "\x00" + runID }

// PutReasoningScore upserts a run's reasoning score.
func (s *Store) PutReasoningScore(ctx context.Context, sc reasoning.RunScore) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.withStateTxLocked(ctx, func() error {
		sc.ScoredAt = now()
		id := scoreKey(sc.TenantID, sc.RunID)
		rec := reasoningScoreRec{TenantID: sc.TenantID, Score: sc}

		s.put("reasoningscore", id, sc.TenantID, 0, rec)
		return nil
	})
}

// ReasoningScore returns one run's score.
func (s *Store) ReasoningScore(ctx context.Context, tenantID, runID string) (reasoning.RunScore, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok, err := readObject[reasoningScoreRec](ctx, s.db, "reasoningscore", scoreKey(tenantID, runID))
	if err != nil {
		return reasoning.RunScore{}, err
	}
	if !ok {
		return reasoning.RunScore{}, domain.ErrNotFound
	}
	sc := rec.Score
	sc.TenantID = tenantID
	return sc, nil
}

// ReasoningScores lists scores, newest first.
func (s *Store) ReasoningScores(ctx context.Context, tenantID string, f reasoning.ScoreFilter) ([]reasoning.RunScore, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	limit := f.Limit
	if limit <= 0 {
		limit = 1000
	}
	limit = min(limit, 10000)
	var out []reasoning.RunScore
	err := visitObjects(ctx, s.db, `SELECT data FROM objects WHERE kind='reasoningscore' AND parent=? ORDER BY rtrim(json_extract(data,'$.score.scored_at'),'Z') DESC,id`, func(rec reasoningScoreRec) bool {
		sc := rec.Score
		if rec.TenantID != tenantID || (f.ProfileID != "" && sc.ProfileID != f.ProfileID) ||
			(f.Version != 0 && sc.ProfileVersion != f.Version) || (f.Service != "" && sc.Service != f.Service) ||
			sc.ScoredAt.Before(f.Since) {
			return true
		}
		sc.TenantID = tenantID
		out = append(out, sc)
		return len(out) < limit
	}, tenantID)
	return out, err
}

// RunMemoryIDs lists the memories a run retrieved.
func (s *Store) RunMemoryIDs(ctx context.Context, tenantID, runID string) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ensureRunLocked(ctx, runID); err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	var out []string
	for _, st := range sortedSteps(s.steps, runID) {
		if st.TenantID != tenantID {
			continue
		}
		for _, h := range s.memHits[st.ID] {
			if !seen[h.MemoryID] {
				seen[h.MemoryID] = true
				out = append(out, h.MemoryID)
			}
		}
	}
	sort.Strings(out)
	return out, nil
}

// DeleteOldReasoningScores removes scores last computed before cutoff.
func (s *Store) DeleteOldReasoningScores(ctx context.Context, cutoff time.Time, limit int) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return writeValueLocked(ctx, s, func() (int64, error) {
		if limit <= 0 {
			limit = -1
		}
		rows, err := s.db.QueryContext(ctx, `SELECT id FROM objects WHERE kind='reasoningscore' AND rtrim(json_extract(data,'$.score.scored_at'),'Z')<? ORDER BY rtrim(json_extract(data,'$.score.scored_at'),'Z'),id LIMIT ?`, cutoff.UTC().Format(sqliteTimestamp), limit)
		if err != nil {
			return 0, err
		}
		defer rows.Close()
		var n int64
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				return 0, err
			}
			s.del("reasoningscore", id)
			n++
		}
		return n, rows.Err()
	})
}
