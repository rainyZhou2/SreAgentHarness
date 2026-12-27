package localstore

import (
	"context"
	"time"

	"go-sre-harness/internal/domain"
)

type triggerClaimRec struct {
	TenantID  string    `json:"tenant_id"`
	Key       string    `json:"key"`
	ClaimID   string    `json:"claim_id"`
	RunID     string    `json:"run_id,omitempty"`
	Hits      int       `json:"hits"`
	FirstSeen time.Time `json:"first_seen"`
	LastSeen  time.Time `json:"last_seen"`
	ExpiresAt time.Time `json:"expires_at"`
}

func triggerKey(tenantID, key string) string { return tenantID + "\x00" + key }

func (s *Store) ClaimTrigger(ctx context.Context, tenantID, key string, window time.Duration, extend bool) (domain.TriggerClaim, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return writeValueLocked(ctx, s, func() (domain.TriggerClaim, error) {
		t := now()
		id := triggerKey(tenantID, key)
		rec, ok := s.triggerClaims[id]
		fresh := !ok || !rec.ExpiresAt.After(t)
		if fresh {
			rec = triggerClaimRec{TenantID: tenantID, Key: key, ClaimID: newID(), Hits: 1, FirstSeen: t, LastSeen: t,
				ExpiresAt: t.Add(window)}
		} else {
			rec.Hits++
			rec.LastSeen = t
			if extend {
				rec.ExpiresAt = t.Add(window)
			}
		}
		storeEntry(s.buf, s.triggerClaims, id, rec)
		s.put("triggerclaim", id, tenantID, 0, rec)
		return domain.TriggerClaim{ID: rec.ClaimID, Fresh: fresh, RunID: rec.RunID, Hits: rec.Hits, ExpiresAt: rec.ExpiresAt}, nil
	})
}

// BindTrigger records the run that handles a claim.
func (s *Store) BindTrigger(ctx context.Context, tenantID, key, claimID, runID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.withStateTxLocked(ctx, func() error {
		id := triggerKey(tenantID, key)
		rec, ok := s.triggerClaims[id]
		if !ok || rec.ClaimID != claimID {
			return nil
		}
		rec.RunID = runID
		storeEntry(s.buf, s.triggerClaims, id, rec)
		s.put("triggerclaim", id, tenantID, 0, rec)
		return nil
	})
}

// ReleaseTrigger drops a claim so the next event starts a new run.
func (s *Store) ReleaseTrigger(ctx context.Context, tenantID, key, claimID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.withStateTxLocked(ctx, func() error {
		id := triggerKey(tenantID, key)
		if rec, ok := s.triggerClaims[id]; ok && rec.ClaimID == claimID {
			removeEntry(s.buf, s.triggerClaims, id)
			s.del("triggerclaim", id)
		}
		return nil
	})
}

// PurgeTriggerClaims deletes claims that expired before the given time.
func (s *Store) PurgeTriggerClaims(ctx context.Context, before time.Time, limit int) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return writeValueLocked(ctx, s, func() (int64, error) {
		var n int64
		for id, rec := range s.triggerClaims {
			if limit > 0 && n >= int64(limit) {
				break
			}
			if rec.ExpiresAt.Before(before) {
				removeEntry(s.buf, s.triggerClaims, id)
				s.del("triggerclaim", id)
				n++
			}
		}
		return n, nil
	})
}

// CountActions counts planned action intents of a tool since the given time.
func (s *Store) CountActions(ctx context.Context, tenantID, tool, target string, since time.Time) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	err := visitObjects(ctx, s.db, `SELECT st.data FROM objects i JOIN objects st ON st.id=i.id AND st.kind='step' WHERE i.kind='intentstep'`, func(st domain.Step) bool {
		in, ok := s.intents[s.intentStep[st.ID]]
		if ok && st.TenantID == tenantID && !st.CreatedAt.Before(since) && in.ToolName == tool && (target == "" || in.Target == target) {
			n++
		}
		return true
	})
	return n, err
}
