package cpsql

import (
	"context"
	"fmt"
	"testing"
	"time"

	"go-sre-harness/internal/work"
)

func TestWeightedBatchDoesNotGiveWholeQueueToFirstTenant(t *testing.T) {
	runStoreContract(t, true, func(t *testing.T, s *Store) {
		a, b := tenant(), tenant()
		s.Fairness = Fairness{FairTenants: true, TenantWeights: map[string]int{a: 1, b: 3}, Aging: time.Minute, MaxBoost: 4}
		for _, tn := range []string{a, b} {
			for i := 0; i < 12; i++ {
				n := newWork(tn, fmt.Sprint(i))
				n.Now = t0.Add(time.Duration(i) * time.Millisecond)
				if tn == b {
					n.Now = n.Now.Add(time.Second)
				}
				if _, _, err := s.CreateWork(t.Context(), n); err != nil {
					t.Fatal(err)
				}
			}
		}
		for i := range 2 {
			ws, err := s.ClaimQueue(t.Context(), "sched", work.QueueIncident, t0.Add(2*time.Minute), time.Minute, 8)
			if err != nil || len(ws) != 8 {
				t.Fatalf("len=%d err=%v", len(ws), err)
			}
			counts := map[string]int{}
			for _, w := range ws {
				counts[w.TenantID]++
				if w.LeaseOwner != "sched" || w.LeaseEpoch != 1 {
					t.Fatal(w.ID)
				}
			}
			if counts[a] != 2 || counts[b] != 6 {
				t.Fatalf("batch %d got %v, want 2:6", i, counts)
			}
		}
	})
}

func TestPostgresQueueBatchSkipsLocksAndOrdersRows(t *testing.T) {
	runStoreContract(t, true, func(t *testing.T, s *Store) {
		if s.d != Postgres {
			return
		}
		tn := tenant()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		var ids []string
		for i := range 5 {
			n := newWork(tn, fmt.Sprint(i))
			n.Now = t0.Add(time.Duration(i) * time.Second)
			w, _, err := s.CreateWork(ctx, n)
			if err != nil {
				t.Fatal(err)
			}
			ids = append(ids, w.ID)
		}
		tx, err := s.DB().BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if _, err = tx.ExecContext(ctx, "SELECT id FROM agent_works WHERE id=$1 FOR UPDATE", ids[0]); err != nil {
			t.Fatal(err)
		}
		for i := range 2 {
			batch, err := s.ClaimQueue(ctx, "scheduler", work.QueueIncident, t0, time.Minute, 2)
			if err != nil || len(batch) != 2 || batch[0].ID != ids[2*i+1] || batch[1].ID != ids[2*i+2] {
				t.Fatalf("unexpected ordered batch %d: %v %v", i, batch, err)
			}
		}
	})
}

func TestFairQueueCountsOnlyActiveLeasesInSameQueue(t *testing.T) {
	runStoreContract(t, true, func(t *testing.T, s *Store) {
		a, b := tenant(), tenant()
		s.Fairness = Fairness{FairTenants: true}
		add := func(tenantID string, q work.Queue, seq int) work.Work {
			t.Helper()
			n := newWork(tenantID, fmt.Sprint(seq))
			n.Now = t0.Add(time.Duration(seq) * time.Second)
			n.Queue, n.ActorType, n.ActorID = q, "user", "operator"
			w, _, err := s.CreateWork(t.Context(), n)
			if err != nil {
				t.Fatal(err)
			}
			return w
		}
		now := t0.Add(time.Minute)
		add(a, work.QueueIncident, 0)
		add(b, work.QueueRoutine, 1)
		add(b, work.QueueRoutine, 2)
		busy, err := s.ClaimDueWorks(t.Context(), "first", now, time.Minute, 3)
		if err != nil || len(busy) != 3 {
			t.Fatalf("initial claims: count=%d err=%v", len(busy), err)
		}
		oldest := add(a, work.QueueIncident, 3)
		unoccupied := add(b, work.QueueIncident, 4)
		another := add(b, work.QueueIncident, 5)
		batch, err := s.ClaimDueWorks(t.Context(), "next", now, time.Minute, 8)
		if err != nil || len(batch) != 3 || batch[0].ID != unoccupied.ID || batch[1].ID != oldest.ID || batch[2].ID != another.ID {
			t.Fatalf("fair claim order: got %v err=%v", batch, err)
		}
	})
}
