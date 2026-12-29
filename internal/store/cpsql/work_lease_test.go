package cpsql

import (
	"errors"
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/work"
)

func expireWorkLease(t *testing.T, s *Store, w work.Work) {
	t.Helper()
	if _, err := s.db.ExecContext(t.Context(), s.q(`UPDATE agent_works SET lease_until=? WHERE tenant_id=? AND id=?`),
		s.t(time.Unix(1, 0)), w.TenantID, w.ID); err != nil {
		t.Fatal(err)
	}
}

func TestWorkLeaseSameOwnerReclaim(t *testing.T) {
	runStoreContract(t, true, func(t *testing.T, s *Store) {
		ctx := t.Context()
		now := time.Now().UTC().Truncate(time.Microsecond)
		s.Clock = func() time.Time { return now }
		n := newWork(tenant(), "reclaim")
		n.Now = now.Add(-time.Hour)
		w, _, err := s.CreateWork(ctx, n)
		if err != nil {
			t.Fatal(err)
		}
		claim := func() work.Work {
			t.Helper()
			got, err := s.ClaimDueWorks(ctx, "driver", now, time.Minute, 1)
			if err != nil || len(got) != 1 || got[0].ID != w.ID {
				t.Fatalf("claim returned %d works: %v", len(got), err)
			}
			return got[0]
		}
		first := claim()
		expireWorkLease(t, s, first)
		m := work.Mutation{TenantID: w.TenantID, WorkID: w.ID, ActorType: "system", ExpectedVersion: w.Version,
			LeaseOwner: "driver", LeaseEpoch: first.LeaseEpoch, Status: st(work.StatusActive), ReleaseLease: true, Now: time.Unix(0, 0)}
		if _, err := s.ApplyWork(ctx, m); !errors.Is(err, work.ErrLeaseLost) {
			t.Fatalf("backdated mutation after lease expiry: %v", err)
		}
		if err := s.ReleaseWork(ctx, w.TenantID, w.ID, "driver", first.LeaseEpoch, now); !errors.Is(err, work.ErrLeaseLost) {
			t.Fatalf("expired release: %v", err)
		}
		second := claim()
		if first.LeaseEpoch != 1 || second.LeaseEpoch != 2 || first.Version != second.Version {
			t.Fatalf("epochs %d -> %d, versions %d -> %d", first.LeaseEpoch, second.LeaseEpoch, first.Version, second.Version)
		}
		publishPendingWorkMessages(t, s)
		m.Now = now
		for _, epoch := range []int64{0, first.LeaseEpoch} {
			m.LeaseEpoch = epoch
			if _, err := s.ApplyWork(ctx, m); !errors.Is(err, work.ErrLeaseLost) {
				t.Fatalf("update for epoch %d: %v", epoch, err)
			}
			if err := s.ReleaseWork(ctx, w.TenantID, w.ID, "driver", epoch, now); !errors.Is(err, work.ErrLeaseLost) {
				t.Fatalf("release for epoch %d: %v", epoch, err)
			}
		}
		if err := s.ReleaseWork(ctx, w.TenantID, w.ID, "other", second.LeaseEpoch, now); !errors.Is(err, work.ErrLeaseLost) {
			t.Fatalf("foreign release: %v", err)
		}
		if msgs := publishPendingWorkMessages(t, s); len(msgs) != 0 {
			t.Fatalf("stale release enqueued %d wakeups", len(msgs))
		}
		current, err := s.GetWork(ctx, w.TenantID, w.ID)
		if err != nil || current.Version != second.Version || current.LastSeq != second.LastSeq || current.LeaseEpoch != second.LeaseEpoch ||
			current.LeaseOwner != second.LeaseOwner || current.LeaseUntil == nil || !current.LeaseUntil.Equal(*second.LeaseUntil) ||
			current.WakeAt == nil || !current.WakeAt.Equal(*second.WakeAt) {
			t.Fatalf("late pass changed current lease or schedule: %v", err)
		}
		m.LeaseEpoch = second.LeaseEpoch
		m.ExpectedVersion = 0
		if _, err := s.ApplyWork(ctx, m); !errors.Is(err, work.ErrInvalid) {
			t.Fatalf("scheduler update without Work version: %v", err)
		}
		m.ExpectedVersion = second.Version
		if _, err := s.ApplyWork(ctx, m); err != nil {
			t.Fatal(err)
		}
		if third := claim(); third.LeaseEpoch != 3 {
			t.Fatalf("release reset epoch: %d", third.LeaseEpoch)
		}
	})
}

func TestWorkLeaseClock(t *testing.T) {
	runStoreContract(t, true, func(t *testing.T, s *Store) {
		ctx := t.Context()
		now := time.Now().UTC().Truncate(time.Microsecond)
		s.Clock = func() time.Time { return now }
		n := newWork(tenant(), "lease")
		n.Now = now.Add(-time.Hour)
		w, _, err := s.CreateWork(ctx, n)
		if err != nil {
			t.Fatal(err)
		}
		s.Fairness = Fairness{Aging: time.Second, MaxBoost: 2, TenantWeights: map[string]int{w.TenantID: 2}}
		claim := func(owner string) []work.Work {
			t.Helper()
			got, err := s.ClaimQueue(ctx, owner, w.Queue, now, time.Minute, 1)
			if err != nil {
				t.Fatal(err)
			}
			return got
		}
		if first := claim("first"); len(first) != 1 || first[0].ID != w.ID {
			t.Fatalf("first claim returned %d works", len(first))
		}
		if s.d == Postgres {
			now = now.Add(24 * time.Hour)
			if len(claim("fast-clock")) != 0 {
				t.Fatal("fast scheduler clock stole a live PostgreSQL lease")
			}
			if depth, err := s.QueueDepth(ctx, w.Queue, now); err != nil || depth != 0 {
				t.Fatalf("leased work counted due: %d, %v", depth, err)
			}
			if _, err := s.db.ExecContext(ctx, `UPDATE agent_works SET reason='queued: test',
				wake_at=clock_timestamp()+interval '2 days' WHERE tenant_id=$1 AND id=$2`, w.TenantID, w.ID); err != nil {
				t.Fatal(err)
			}
			if n, err := s.WakeDeferred(ctx, w.TenantID, now, 1); err != nil || n != 0 {
				t.Fatalf("fast scheduler changed a live holder's wake: %d, %v", n, err)
			}
		} else {
			now = now.Add(time.Minute)
			if len(claim("second")) != 1 {
				t.Fatal("SQLite lease not reclaimable at its exact deadline")
			}
		}
	})
}

func TestDispatchRequiresCurrentClaimAndKeepsOriginalEffect(t *testing.T) {
	runStoreContract(t, true, func(t *testing.T, s *Store) {
		ctx := t.Context()
		now := time.Now().UTC().Truncate(time.Microsecond)
		s.Clock = func() time.Time { return now }
		rec := budgetAction(t, s, tenant(), "target", nil)
		if err := s.WakeWork(ctx, rec.TenantID, rec.WorkID, "ready", "system", "test", nil); err != nil {
			t.Fatal(err)
		}
		claim := func() work.Work {
			t.Helper()
			items, err := s.ClaimDueWorks(ctx, "scheduler", now, time.Minute, 1)
			if err != nil || len(items) != 1 {
				t.Fatalf("claim returned %d works: %v", len(items), err)
			}
			return items[0]
		}
		first := claim()
		expireWorkLease(t, s, first)
		next := claim()
		rec.State, rec.MayHaveDispatched, rec.DispatchedAt = action.StateDispatched, true, &now
		req := action.DispatchClaim{LockUntil: now.Add(time.Minute)}
		rejected := rec
		rejected.State = action.StateRejected
		if _, err := s.UpdateAction(ctx, rejected, rec.Version); !errors.Is(err, work.ErrLeaseLost) {
			t.Fatalf("refusal without authority: %v", err)
		}
		if _, err := s.ClaimDispatch(ctx, rec, rec.Version, req); !errors.Is(err, work.ErrLeaseLost) {
			t.Fatalf("dispatch without authority: %v", err)
		}
		req.Authority = &action.WorkAuthority{WorkID: rec.WorkID, ExpectedVersion: first.Version, LeaseOwner: first.LeaseOwner, LeaseEpoch: first.LeaseEpoch}
		if _, err := s.ClaimDispatch(ctx, rec, rec.Version, req); !errors.Is(err, work.ErrLeaseLost) {
			t.Fatalf("late dispatch: %v", err)
		}
		req.Authority.LeaseEpoch = next.LeaseEpoch
		req.Authority.ExpectedVersion++
		if _, err := s.ClaimDispatch(ctx, rec, rec.Version, req); !errors.Is(err, work.ErrVersionConflict) {
			t.Fatalf("wrong version: %v", err)
		}
		req.Authority.ExpectedVersion = next.Version
		dispatched, err := s.ClaimDispatch(ctx, rec, rec.Version, req)
		if err != nil {
			t.Fatal(err)
		}
		expireWorkLease(t, s, next)
		recovered := claim()
		req.Authority.LeaseEpoch = recovered.LeaseEpoch
		if _, err := s.ClaimDispatch(ctx, rec, rec.Version, req); !errors.Is(err, action.ErrVersionConflict) {
			t.Fatalf("repeated dispatch: %v", err)
		}
		dispatched.State, dispatched.DispatchClass = action.StateApplied, action.ConfirmedApplied
		out, err := s.UpdateAction(ctx, dispatched, dispatched.Version)
		if err != nil || out.EffectKey != rec.EffectKey || out.State != action.StateApplied {
			t.Fatalf("lost historical result: %s, %v", out.State, err)
		}
	})
}
