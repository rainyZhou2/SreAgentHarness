package localstore

import (
	"context"
	"sort"
	"time"

	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/memory"
)

// consolidationRec mirrors a consolidation_queue row.
type consolidationRec struct {
	TenantID     string     `json:"tenant_id"`
	RunID        string     `json:"run_id"`
	Status       string     `json:"status"` // PENDING | DONE | FAILED
	Attempts     int        `json:"attempts"`
	ClaimedUntil *time.Time `json:"claimed_until,omitempty"`
	LastError    string     `json:"last_error,omitempty"`
	CreatedAt    time.Time  `json:"created_at"`
}

const maxConsolidationAttempts = 5

func (s *Store) saveConsolidation(r consolidationRec) {
	s.put("consolidation", r.RunID, r.TenantID, 0, r)
}

// ClaimConsolidation claims pending work items, oldest first.
func (s *Store) ClaimConsolidation(ctx context.Context, limit int, claimFor time.Duration) ([]memory.ConsolidationJob, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return writeValueLocked(ctx, s, func() ([]memory.ConsolidationJob, error) {
		if limit <= 0 {
			limit = 1000
		}
		t := now()
		var ready []consolidationRec
		err := visitObjects(ctx, s.db, `SELECT data FROM objects WHERE kind='consolidation' AND json_extract(data,'$.status')='PENDING'
 AND coalesce(json_extract(data,'$.attempts'),0)<? AND coalesce(rtrim(json_extract(data,'$.claimed_until'),'Z'),'')<?
 ORDER BY rtrim(json_extract(data,'$.created_at'),'Z'),id LIMIT ?`, func(r consolidationRec) bool {
			ready = append(ready, r)
			return true
		}, maxConsolidationAttempts, t.Format(sqliteTimestamp), limit)
		if err != nil {
			return nil, err
		}
		out := make([]memory.ConsolidationJob, 0, len(ready))
		until := t.Add(claimFor)
		for _, r := range ready {
			r.Attempts++
			r.ClaimedUntil = &until
			s.saveConsolidation(r)
			out = append(out, memory.ConsolidationJob{TenantID: r.TenantID, RunID: r.RunID})
		}
		return out, nil
	})
}

// CompleteConsolidation marks a work item done or schedules a retry.
func (s *Store) CompleteConsolidation(ctx context.Context, runID string, failure error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.withStateTxLocked(ctx, func() error {
		r, ok, err := readObject[consolidationRec](ctx, s.db, "consolidation", runID)
		if err != nil || !ok {
			return err
		}
		if failure == nil {
			r.Status, r.ClaimedUntil, r.LastError = "DONE", nil, ""
		} else {
			retry := now().Add(30 * time.Second)
			r.ClaimedUntil, r.LastError = &retry, trimErr(failure.Error())
			if r.Attempts >= maxConsolidationAttempts {
				r.Status = "FAILED"
			}
		}
		s.saveConsolidation(r)
		return nil
	})
}

func (s *Store) requeueConsolidationLocked(ctx context.Context, tenantID, runID string) error {
	if err := s.ensureRunLocked(ctx, runID); err != nil {
		return err
	}
	run, ok := s.runs[runID]
	if !ok || run.TenantID != tenantID {
		return domain.ErrNotFound
	}
	s.saveConsolidation(consolidationRec{TenantID: tenantID, RunID: runID, Status: "PENDING", CreatedAt: now()})
	return nil
}

// RequeueConsolidation re-runs consolidation for a run.
func (s *Store) RequeueConsolidation(ctx context.Context, tenantID, runID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.withStateTxLocked(ctx, func() error {
		return s.requeueConsolidationLocked(ctx, tenantID, runID)
	})
}

// RunRecord returns a run with its steps and feedback.
func (s *Store) RunRecord(ctx context.Context, tenantID, runID string) (memory.RunRecord, error) {
	run, err := s.GetRun(ctx, tenantID, runID)
	if err != nil {
		return memory.RunRecord{}, err
	}
	steps, err := s.ListSteps(ctx, tenantID, runID)
	if err != nil {
		return memory.RunRecord{}, err
	}
	fb, err := s.ListFeedback(ctx, tenantID, runID)
	if err != nil {
		return memory.RunRecord{}, err
	}
	return memory.RunRecord{Run: run, Steps: steps, Feedback: fb}, nil
}

// RunCapabilities returns the distinct capabilities a run used.
func (s *Store) RunCapabilities(ctx context.Context, tenantID, runID string) ([]domain.CapabilityRef, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ensureRunLocked(ctx, runID); err != nil {
		return nil, err
	}
	if r, ok := s.runs[runID]; !ok || r.TenantID != tenantID {
		return nil, domain.ErrNotFound
	}
	seen := map[string]bool{}
	var out []domain.CapabilityRef
	if err := s.visitCapabilitiesLocked(ctx, tenantID, runID, func(_ domain.Step, c domain.CapabilityRef) {
		if c.Role != "used" || seen[c.Ref] {
			return
		}
		seen[c.Ref] = true
		out = append(out, c)
	}); err != nil {
		return nil, err
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Ref < out[j].Ref })
	return out, nil
}

func trimErr(s string) string {
	if r := []rune(s); len(r) > 500 {
		return string(r[:500])
	}
	return s
}
