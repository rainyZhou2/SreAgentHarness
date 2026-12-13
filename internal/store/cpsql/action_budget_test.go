package cpsql

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/quota"
	"go-sre-harness/internal/work"
)

func budgetAction(t *testing.T, s *Store, tenantID, target string, needs []quota.Demand) action.Record {
	t.Helper()
	ctx := context.Background()
	w := mustCreate(t, s, tenantID)
	w, err := s.ApplyWork(ctx, work.Mutation{ActorType: "system", ActorID: "test", TenantID: tenantID, WorkID: w.ID, ExpectedVersion: w.Version, Status: st(work.StatusActive), ClearWake: true, Now: s.now()})
	if err != nil {
		t.Fatal(err)
	}
	p := action.Plan{ID: cpkit.NewID(), TenantID: tenantID, WorkID: w.ID, Generation: w.Generation, ActionName: "test.scale", ActionVersion: "1", TargetRef: "deployment://prod/" + target, Args: json.RawMessage(`{}`), Risk: domain.RiskR1, CreatedAt: s.now(), ExpiresAt: s.now().Add(time.Hour), Resources: needs}
	p.Seal()
	r, _, err := s.CreateAction(ctx, action.Record{Plan: p, State: action.StateReady})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func claimBudget(s *Store, r action.Record, observed time.Time, available ...int64) (action.Record, error) {
	now := s.now()
	r.State, r.DispatchedAt = action.StateDispatched, &now
	claim := action.DispatchClaim{LockUntil: now.Add(time.Minute)}
	for j, n := range r.Resources {
		claim.Resources = append(claim.Resources, quota.Quote{Demand: n, Available: available[j], ObservedAt: observed})
	}
	return s.ClaimDispatch(context.Background(), r, r.Version, claim)
}

func TestActionBudgetConcurrentDispatch(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		ctx, tn := context.Background(), tenant()
		needs := []quota.Demand{{Resource: quota.ResourceGPU, Scope: "*", Units: 2}, {Resource: quota.ResourceHourlyCost, Scope: "service://prod/model", Units: 8_000_000}}
		var candidates []action.Record
		for j := 0; j < 8; j++ {
			candidates = append(candidates, budgetAction(t, s, tn, fmt.Sprintf("pool-%d", j), needs))
		}
		var wg sync.WaitGroup
		var mu sync.Mutex
		var accepted, waiting []action.Record
		sample := s.now()
		for _, r := range candidates {
			wg.Add(1)
			go func() {
				defer wg.Done()
				rec, err := claimBudget(s, r, sample, 16, 16_000_000)
				mu.Lock()
				defer mu.Unlock()
				switch {
				case err == nil:
					accepted = append(accepted, rec)
				case errors.Is(err, quota.ErrExhausted):
					waiting = append(waiting, r)
				default:
					t.Errorf("claim: %v", err)
				}
			}()
		}
		wg.Wait()
		if len(accepted) != 2 || len(waiting) != 6 {
			t.Fatalf("accepted=%d waiting=%d", len(accepted), len(waiting))
		}
		bs, err := s.Budgets(ctx, tn)
		if err != nil || len(bs) != 2 {
			t.Fatalf("budgets=%v %v", bs, err)
		}
		for _, b := range bs {
			if b.Reserved != map[string]int64{quota.ResourceGPU: 4, quota.ResourceHourlyCost: 16_000_000}[b.Resource] {
				t.Fatalf("partial reservation: %+v", b)
			}
		}
		holds, err := s.ActiveReservations(ctx, tn, 100)
		if err != nil || len(holds) != 4 {
			t.Fatalf("holds=%v %v", holds, err)
		}
		if err := s.Renew(ctx, tn, holds[0].ID, holds[0].Token, time.Second); !errors.Is(err, quota.ErrFenced) {
			t.Fatalf("ordinary renewal: %v", err)
		}
		if err := s.Release(ctx, tn, holds[0].ID, holds[0].Token); !errors.Is(err, quota.ErrFenced) {
			t.Fatalf("ordinary release: %v", err)
		}
		set := func(r action.Record, state action.State) action.Record {
			r.State = state
			out, err := s.UpdateAction(ctx, r, r.Version)
			if err != nil {
				t.Fatal(err)
			}
			return out
		}
		unknown := set(accepted[0], action.StateEffectUnknown)
		manual := set(unknown, action.StateManualRecovery)
		set(accepted[1], action.StateApplied)
		if _, err := claimBudget(s, waiting[0], s.now(), 16, 16_000_000); !errors.Is(err, quota.ErrExhausted) {
			t.Fatalf("unknown or applied released early: %v", err)
		}
		set(manual, action.StateFailed)
		if _, err := claimBudget(s, waiting[0], sample, 16, 16_000_000); err != nil {
			t.Fatalf("retry: %v", err)
		}
		if _, err := s.UpdateAction(ctx, manual, manual.Version); !errors.Is(err, action.ErrVersionConflict) {
			t.Fatalf("stale update: %v", err)
		}
	})
}

func TestActionBudgetIsolationAndRefresh(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		ctx, tn := context.Background(), tenant()
		need := []quota.Demand{{Resource: quota.ResourceGPU, Scope: "*", Units: 2}}
		r := budgetAction(t, s, tn, "first", need)
		if _, err := dispatchAction(s, r); !errors.Is(err, action.ErrPrecondition) {
			t.Fatalf("unbudgeted dispatch: %v", err)
		}
		applied, err := claimBudget(s, r, s.now(), 2)
		if err != nil {
			t.Fatal(err)
		}
		invalid := applied
		invalid.State = action.StateVerified
		if _, err := s.UpdateAction(ctx, invalid, applied.Version); !errors.Is(err, action.ErrInvalidState) {
			t.Fatalf("skipped effect confirmation: %v", err)
		}
		if _, err := claimBudget(s, budgetAction(t, s, tenant(), "first", need), s.now(), 2); err != nil {
			t.Fatalf("other tenant: %v", err)
		}
		second := budgetAction(t, s, tn, "next", need)
		if _, err := claimBudget(s, second, s.now(), 2); !errors.Is(err, quota.ErrExhausted) {
			t.Fatalf("oversubscribed: %v", err)
		}
		old := s.now().Add(-time.Second)
		for _, state := range []action.State{action.StateApplied, action.StateVerifying, action.StateVerified} {
			applied.State = state
			applied, err = s.UpdateAction(ctx, applied, applied.Version)
			if err != nil {
				t.Fatal(err)
			}
		}
		if _, err := claimBudget(s, second, old, 2); !errors.Is(err, quota.ErrExhausted) {
			t.Fatalf("reused old observation: %v", err)
		}
		if _, err := claimBudget(s, second, s.now(), 2); err != nil {
			t.Fatal(err)
		}
	})
}

func TestSharedNodeCapacity(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		ctx := context.Background()
		cluster := cpkit.NewID()
		n := quota.Demand{Resource: quota.ResourceGPU, Scope: "a100", Cluster: cluster, Device: "nvidia.com/gpu", PerReplica: 4, Units: 4}
		claim := func(r action.Record, sample time.Time) (action.Record, error) {
			now := s.now()
			r.State, r.DispatchedAt = action.StateDispatched, &now
			return s.ClaimDispatch(ctx, r, r.Version, action.DispatchClaim{LockUntil: now.Add(time.Minute), Resources: []quota.Quote{{Demand: r.Resources[0], Available: 8, ObservedAt: sample, Nodes: []quota.NodeCapacity{{UID: "A", Free: 4}, {UID: "B", Free: 4}}}}})
		}
		var records []action.Record
		for j := 0; j < 3; j++ {
			records = append(records, budgetAction(t, s, tenant(), "target", []quota.Demand{n}))
		}
		sample := s.now()
		var wg sync.WaitGroup
		var mu sync.Mutex
		var accepted, waiting []action.Record
		for _, r := range records {
			wg.Add(1)
			go func() {
				defer wg.Done()
				out, err := claim(r, sample)
				mu.Lock()
				defer mu.Unlock()
				switch {
				case err == nil:
					accepted = append(accepted, out)
				case errors.Is(err, quota.ErrExhausted):
					waiting = append(waiting, r)
				default:
					t.Error(err)
				}
			}()
		}
		wg.Wait()
		if len(accepted) != 2 || len(waiting) != 1 {
			t.Fatalf("shared nodes accepted=%d waiting=%d", len(accepted), len(waiting))
		}
		n.Cluster = cpkit.NewID()
		if _, err := claim(budgetAction(t, s, tenant(), "target", []quota.Demand{n}), sample); err != nil {
			t.Fatal(err)
		}
		r := accepted[0]
		for _, state := range []action.State{action.StateApplied, action.StateVerified} {
			r.State = state
			var err error
			r, err = s.UpdateAction(ctx, r, r.Version)
			if err != nil {
				t.Fatal(err)
			}
		}
		if _, err := claim(waiting[0], sample); !errors.Is(err, quota.ErrExhausted) {
			t.Fatalf("stale node quote: %v", err)
		}
		if _, err := claim(waiting[0], s.now()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestGPUQueuePriorityAndReconciliation(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		ctx, tn := context.Background(), tenant()
		need := quota.Demand{Resource: quota.ResourceGPU, Scope: "gpu-pool", Cluster: cpkit.NewID(), Device: "nvidia.com/gpu", PerReplica: 1, Units: 1}
		create := func(name string, priority int) action.Record {
			r := budgetAction(t, s, tn, name, []quota.Demand{need})
			if _, err := s.db.ExecContext(ctx, s.q("UPDATE agent_works SET priority=? WHERE tenant_id=? AND id=?"), priority, tn, r.WorkID); err != nil {
				t.Fatal(err)
			}
			return r
		}
		claim := func(r action.Record) (action.Record, error) {
			now := s.now()
			r.State, r.DispatchedAt = action.StateDispatched, &now
			return s.ClaimDispatch(ctx, r, r.Version, action.DispatchClaim{LockUntil: now.Add(time.Minute), Resources: []quota.Quote{{Demand: need, Available: 1, ObservedAt: now, Nodes: []quota.NodeCapacity{{UID: "n", Free: 1}}}}})
		}
		first, err := claim(create("first", 0))
		if err != nil {
			t.Fatal(err)
		}
		low, high := create("low", -10), create("high", 50)
		for _, r := range []action.Record{low, high} {
			if _, err := claim(r); !errors.Is(err, quota.ErrExhausted) {
				t.Fatal(err)
			}
		}
		if n, err := s.ReconcileBudgets(ctx, s.now()); n != 0 || err != nil {
			t.Fatalf("freed unresolved budget %d %v", n, err)
		}
		incidents, err := s.BudgetIncidents(ctx, tn, s.now().Add(time.Minute))
		if err != nil || len(incidents) != 1 || incidents[0].ActionID != first.ID {
			t.Fatalf("incidents %v %v", incidents, err)
		}
		first.State = action.StateFailed
		if _, err := s.db.ExecContext(ctx, s.q("UPDATE work_actions SET state='FAILED',record=? WHERE tenant_id=? AND id=?"), js(first), tn, first.ID); err != nil {
			t.Fatal(err)
		}
		for _, want := range []int{1, 0} {
			if n, err := s.ReconcileBudgets(ctx, s.now()); n != want || err != nil {
				t.Fatalf("repaired %d want %d: %v", n, want, err)
			}
		}
		if _, err := claim(low); !errors.Is(err, quota.ErrExhausted) {
			t.Fatalf("lower priority took capacity: %v", err)
		}
		winner, err := claim(high)
		if err != nil {
			t.Fatal(err)
		}
		winner.State = action.StateFailed
		if _, err := s.UpdateAction(ctx, winner, winner.Version); err != nil {
			t.Fatal(err)
		}
		k := capacityKeys(low, need)
		if _, err := s.db.ExecContext(ctx, s.q("UPDATE capacity_waiters SET queued_at=? WHERE pool_key=? AND claim_key=?"), s.t(s.now().Add(-2*time.Hour)), k.pool, k.claim); err != nil {
			t.Fatal(err)
		}
		if _, err := claim(create("late", 50)); !errors.Is(err, quota.ErrExhausted) {
			t.Fatalf("starved long-waiting request: %v", err)
		}
		if _, err := claim(low); err != nil {
			t.Fatal(err)
		}
	})
}

func TestFailoverSharedHeadroom(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		n := quota.Demand{Resource: quota.ResourceTraffic, Cluster: cpkit.NewID(), Scope: "service://prod/model", Units: 45}
		first, err := claimBudget(s, budgetAction(t, s, tenant(), "route1", []quota.Demand{n}), s.now(), 70)
		if err != nil {
			t.Fatal(err)
		}
		other := budgetAction(t, s, tenant(), "route2", []quota.Demand{n})
		if _, err = claimBudget(s, other, s.now(), 70); !errors.Is(err, quota.ErrExhausted) {
			t.Fatalf("overbooked remote: %v", err)
		}
		first.State = action.StateFailed
		if _, err = s.UpdateAction(context.Background(), first, first.Version); err != nil {
			t.Fatal(err)
		}
		if _, err = claimBudget(s, other, s.now(), 70); err != nil {
			t.Fatal(err)
		}
	})
}
