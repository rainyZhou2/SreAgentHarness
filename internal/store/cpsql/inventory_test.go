package cpsql

import (
	"errors"
	"sync"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/inventory"
	"go-sre-harness/internal/placement"
	"go-sre-harness/internal/quota"
)

func TestInventoryFenceAndTakeover(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		ctx := t.Context()
		cluster := cpkit.NewID()
		db := s.Inventory()
		var a, b inventory.Lease
		var e1, e2 error
		var wg sync.WaitGroup
		wg.Go(func() { a, e1 = db.Acquire(ctx, cluster, "a") })
		wg.Go(func() { b, e2 = db.Acquire(ctx, cluster, "b") })
		wg.Wait()
		if e1 != nil {
			a, b, e1, e2 = b, a, e2, e1
		}
		if e1 != nil || !errors.Is(e2, inventory.ErrFenced) || a.Epoch != 1 {
			t.Fatal(a, b, e1, e2)
		}
		if _, _, err := db.Current(ctx, cluster); !errors.Is(err, inventory.ErrIncomplete) {
			t.Fatal("cold read", err)
		}
		v := inventory.NewIndex().View()
		now := time.Now().UTC().Add(-time.Second).Truncate(time.Microsecond)
		v.NodesAt = inventory.Watermark{Version: "x", At: now}
		v.PodsAt = inventory.Watermark{Version: "y", At: now}
		if err := db.Publish(ctx, a, v); err != nil {
			t.Fatal(err)
		}
		got, epoch, err := db.Current(ctx, cluster)
		if err != nil || epoch != 1 || got.NodesAt.Version != "x" || got.PodsAt.Version != "y" {
			t.Fatal(got, epoch, err)
		}
		if err := db.Check(ctx, cluster, a.Epoch, now); err != nil {
			t.Fatal(err)
		}
		if err := db.Check(ctx, cluster, a.Epoch, now.Add(-time.Hour)); !errors.Is(err, inventory.ErrFenced) {
			t.Fatal(err)
		}
		if _, err := s.db.ExecContext(ctx, s.q("UPDATE inventory_owners SET lease_until=? WHERE cluster_uid=?"), s.t(now), cluster); err != nil {
			t.Fatal(err)
		}
		if err := db.Check(ctx, cluster, a.Epoch, now); !errors.Is(err, inventory.ErrFenced) {
			t.Fatal(err)
		}
		next, err := db.Acquire(ctx, cluster, "next")
		if err != nil || next.Epoch != 2 {
			t.Fatal(next, err)
		}
		if _, _, err := db.Current(ctx, cluster); !errors.Is(err, inventory.ErrIncomplete) {
			t.Fatal("old snapshot reused", err)
		}
		if err := db.Publish(ctx, next, v); err != nil {
			t.Fatal(err)
		}
		if err := db.Publish(ctx, a, v); !errors.Is(err, inventory.ErrFenced) {
			t.Fatal(err)
		}
		if err := db.Invalidate(ctx, a); !errors.Is(err, inventory.ErrFenced) {
			t.Fatal(err)
		}
		if err := db.Check(ctx, cluster, next.Epoch, now); err != nil {
			t.Fatal(err)
		}
		if err := db.Invalidate(ctx, next); err != nil {
			t.Fatal(err)
		}
		if _, _, err := db.Current(ctx, cluster); !errors.Is(err, inventory.ErrIncomplete) {
			t.Fatal("gap ignored", err)
		}
		n := quota.Demand{Resource: quota.ResourceGPU, Cluster: cluster, Device: "nvidia.com/gpu", PerReplica: 1, Scope: "scope", Units: 1, InventoryEpoch: next.Epoch}
		r := budgetAction(t, s, tenant(), "target", []quota.Demand{n})
		dispatch := s.now()
		r.State, r.DispatchedAt = action.StateDispatched, &dispatch
		_, err = s.ClaimDispatch(ctx, r, r.Version, action.DispatchClaim{LockUntil: dispatch.Add(time.Minute), Resources: []quota.Quote{{Demand: n, Available: 1, ObservedAt: now, InventoryAsOf: now, Nodes: []quota.NodeCapacity{{UID: "node", Free: 1}}}}})
		if !errors.Is(err, inventory.ErrFenced) {
			t.Fatalf("expired owner admitted: %v", err)
		}
	})
}

func TestInventoryBindingProof(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		ctx := t.Context()
		cluster := cpkit.NewID()
		db := s.Inventory()
		l, err := db.Acquire(ctx, cluster, "reader")
		if err != nil {
			t.Fatal(err)
		}
		v := inventory.NewIndex().View()
		now := time.Now().UTC().Add(-time.Second).Truncate(time.Microsecond)
		v.NodesAt = inventory.Watermark{Version: "x", At: now}
		v.PodsAt = inventory.Watermark{Version: "y", At: now}
		if err := db.Publish(ctx, l, v); err != nil {
			t.Fatal(err)
		}
		n := quota.Demand{Resource: quota.ResourceGPU, Cluster: cluster, Device: "nvidia.com/gpu", PerReplica: 1, Scope: "scope", Units: 1, InventoryEpoch: l.Epoch}
		r := budgetAction(t, s, tenant(), "target", []quota.Demand{n})
		r.ID, r.TargetUID, r.TargetVersion = cpkit.NewID(), "d", "1"
		r.Plan.Seal()
		r, _, err = s.CreateAction(ctx, r)
		if err != nil {
			t.Fatal(err)
		}
		dispatch := s.now()
		r.State, r.DispatchedAt = action.StateDispatched, &dispatch
		r, err = s.ClaimDispatch(ctx, r, r.Version, action.DispatchClaim{LockUntil: dispatch.Add(time.Minute), Resources: []quota.Quote{{Demand: n, Available: 1, ObservedAt: now, InventoryAsOf: now, Nodes: []quota.NodeCapacity{{UID: "node", Free: 1}}}}})
		if err != nil {
			t.Fatal(err)
		}
		r.State = action.StateApplied
		r, err = s.UpdateAction(ctx, r, r.Version)
		if err != nil {
			t.Fatal(err)
		}
		r.State = action.StateVerifying
		ok := true
		r.Inspect = &action.InspectResult{Applied: &ok, Ready: &ok, Bindings: []quota.Binding{{Cluster: cluster, Device: n.Device, TargetUID: "d", Generation: "2", PodUID: "p", NodeUID: "node", Instance: "gpu-a", Parent: "gpu-a"}}}
		if _, err := s.UpdateAction(ctx, r, r.Version); !errors.Is(err, quota.ErrFenced) {
			t.Fatalf("missing target proof ignored: %v", err)
		}
		r.Inspect = nil
		r, err = s.UpdateAction(ctx, r, r.Version)
		if err != nil {
			t.Fatal(err)
		}
		r.State = action.StateVerified
		if _, err := s.UpdateAction(ctx, r, r.Version); !errors.Is(err, quota.ErrFenced) {
			t.Fatalf("released without binding proof: %v", err)
		}
		r.State = action.StateVerifying
		r.Inspect = &action.InspectResult{Applied: &ok, Ready: &ok, Bindings: []quota.Binding{{Cluster: cluster, Device: n.Device, TargetUID: "d", Generation: "2", PodUID: "p", NodeUID: "other", Instance: "gpu-a", Parent: "gpu-a", ObservedAt: s.now()}}}
		if _, err := s.UpdateAction(ctx, r, r.Version); !errors.Is(err, quota.ErrFenced) {
			t.Fatalf("unreflected binding accepted: %v", err)
		}
		if holds, err := s.ActiveReservations(ctx, r.TenantID, 10); err != nil || len(holds) != 1 {
			t.Fatal("unreflected proof released reservation", holds, err)
		}
		v.Nodes = []v1.Node{{ObjectMeta: meta.ObjectMeta{Name: "n", UID: "other"}}}
		v.Occupied["n"] = placement.Occupancy{GPUs: map[v1.ResourceName]map[string]int64{"nvidia.com/gpu": {"p": 1}}}
		at := s.now().UTC().Truncate(time.Microsecond)
		v.NodesAt = inventory.Watermark{Version: "x2", At: at}
		v.PodsAt = inventory.Watermark{Version: "y2", At: at}
		if err := db.Publish(ctx, l, v); err != nil {
			t.Fatal(err)
		}
		if err := db.Invalidate(ctx, l); err != nil {
			t.Fatal(err)
		}
		replacement, err := db.Acquire(ctx, cluster, "replacement")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.UpdateAction(ctx, r, r.Version); !errors.Is(err, quota.ErrFenced) {
			t.Fatalf("old snapshot accepted after takeover: %v", err)
		}
		if err := db.Publish(ctx, replacement, v); err != nil {
			t.Fatal(err)
		}
		r, err = s.UpdateAction(ctx, r, r.Version)
		if err != nil {
			t.Fatal(err)
		}
		if holds, err := s.ActiveReservations(ctx, r.TenantID, 10); err != nil || len(holds) != 0 {
			t.Fatal(holds, err)
		}
		r.State = action.StateVerified
		if _, err := s.UpdateAction(ctx, r, r.Version); err != nil {
			t.Fatalf("double release: %v", err)
		}
		var count int
		if err := s.db.QueryRowContext(ctx, s.q("SELECT COUNT(*) FROM capacity_bindings WHERE claim_key=?"), capacityKeys(r, n).claim).Scan(&count); err != nil || count != 1 {
			t.Fatal(count, err)
		}
	})
}
