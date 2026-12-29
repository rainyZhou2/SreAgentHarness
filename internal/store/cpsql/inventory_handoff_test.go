package cpsql

import (
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"go-sre-harness/internal/inventory"
)

func TestInventoryHandoff(t *testing.T) {
	runStoreContract(t, true, func(t *testing.T, s *Store) {
		ctx := t.Context()
		db := s.Inventory()
		uid := "east"
		claim := func(id string, capacity int) inventory.Lease {
			t.Helper()
			leases, err := db.Rebalance(ctx, inventory.Collector{ID: id, Capacity: capacity, Clusters: []string{uid}})
			if err != nil || len(leases) != 1 {
				t.Fatalf("claim %s: %+v %v", id, leases, err)
			}
			return leases[0]
		}
		now := time.Now().UTC().Truncate(time.Microsecond).Add(-3 * time.Second)
		view := inventory.NewIndex().View()
		view.NodesAt = inventory.Watermark{Version: "n", At: now}
		view.PodsAt = inventory.Watermark{Version: "p", At: now}
		a := claim("a", 1)
		if err := db.Publish(ctx, a, view); err != nil {
			t.Fatal(err)
		}
		b := claim("b", 4)
		if b.Epoch <= a.Epoch || claim("b", 4) != b || claim("a", 1) != a {
			t.Fatal(a, b)
		}
		bad := view
		bad.PodsAt = inventory.Watermark{}
		if err := db.Publish(ctx, b, bad); !errors.Is(err, inventory.ErrIncomplete) {
			t.Fatal("cold switch", err)
		}
		if err := db.Check(ctx, uid, a.Epoch, now); err != nil {
			t.Fatal("incumbent fenced during warmup", err)
		}
		newer := view
		newer.NodesAt.At = now.Add(time.Second)
		if err := db.Publish(ctx, a, newer); err != nil {
			t.Fatal(err)
		}
		if err := db.Publish(ctx, b, view); !errors.Is(err, inventory.ErrIncomplete) {
			t.Fatal("regressed node watermark", err)
		}
		if err := db.Invalidate(ctx, b); err != nil {
			t.Fatal(err)
		}
		b2 := claim("b", 4)
		if b2.Epoch <= b.Epoch {
			t.Fatal("reused aborted epoch", b, b2)
		}
		if err := db.Publish(ctx, b, newer); !errors.Is(err, inventory.ErrFenced) {
			t.Fatal("aborted candidate published", err)
		}
		if _, epoch, err := db.Current(ctx, uid); err != nil || epoch != a.Epoch {
			t.Fatal(epoch, err)
		}
		if err := db.Publish(ctx, b2, newer); err != nil {
			t.Fatal(err)
		}
		if _, epoch, err := db.Current(ctx, uid); err != nil || epoch != b2.Epoch {
			t.Fatal(epoch, err)
		}
		if err := db.Check(ctx, uid, a.Epoch, now); !errors.Is(err, inventory.ErrFenced) {
			t.Fatal("old dispatch", err)
		}
		if err := db.Publish(ctx, a, view); !errors.Is(err, inventory.ErrFenced) {
			t.Fatal("old publish", err)
		}
		if err := db.Invalidate(ctx, a); !errors.Is(err, inventory.ErrFenced) {
			t.Fatal("old release", err)
		}
		if err := db.Check(ctx, uid, b2.Epoch, now); err != nil {
			t.Fatal(err)
		}
		if _, err := s.db.ExecContext(ctx, s.q("UPDATE inventory_snapshots SET nodes_at=NULL WHERE cluster_uid=?"), uid); err != nil {
			t.Fatal(err)
		}
		if err := db.Check(ctx, uid, b2.Epoch, now); !errors.Is(err, inventory.ErrFenced) {
			t.Fatal("dispatch without source watermark", err)
		}
		if _, _, err := db.Current(ctx, uid); !errors.Is(err, inventory.ErrIncomplete) {
			t.Fatal("missing source watermark", err)
		}
	})
}

func TestInventoryColdStartLimit(t *testing.T) {
	runStoreContract(t, true, func(t *testing.T, s *Store) {
		ctx, db := t.Context(), s.Inventory()
		member := inventory.Collector{ID: "first", Capacity: 1, Clusters: []string{"c1", "c2", "c3", "c4", "c5"}}
		initial, err := db.Rebalance(ctx, member)
		if err != nil || len(initial) != inventory.MaxColdStarts {
			t.Fatal(initial, err)
		}
		other := inventory.Collector{ID: "second", Capacity: 10, Clusters: []string{"c1", "c6"}}
		if leases, err := db.Rebalance(ctx, other); err != nil || len(leases) > 0 {
			t.Fatal("cold start budget exceeded", leases, err)
		}
		now := time.Now().UTC().Truncate(time.Microsecond).Add(-time.Second)
		v := inventory.NewIndex().View()
		v.NodesAt = inventory.Watermark{Version: "n", At: now}
		v.PodsAt = inventory.Watermark{Version: "p", At: now}
		if err := db.Publish(ctx, initial[1], v); err != nil {
			t.Fatal(err)
		}
		leases, err := db.Rebalance(ctx, other)
		if err != nil || len(leases) != 1 || leases[0].ClusterUID != "c6" {
			t.Fatal("duplicate cold build for c1", leases, err)
		}
		if err := db.Publish(ctx, initial[0], v); err != nil {
			t.Fatal(err)
		}
		leases, err = db.Rebalance(ctx, other)
		if err != nil || len(leases) != 2 || leases[0].ClusterUID != "c1" {
			t.Fatal("candidate missing after incumbent ready", leases, err)
		}
		if next, err := db.Rebalance(ctx, member); err != nil || len(next) != len(initial) {
			t.Fatal("candidate missing from cold start budget", next, err)
		}
		if _, err := s.db.ExecContext(ctx, s.q("UPDATE inventory_owners SET lease_until=?,candidate_until=? WHERE cluster_uid='c1'"), s.t(now), s.t(now)); err != nil {
			t.Fatal(err)
		}
		if err := db.Publish(ctx, leases[0], v); !errors.Is(err, inventory.ErrFenced) {
			t.Fatal("expired candidate published", err)
		}
		newLeases, err := db.Rebalance(ctx, other)
		if err != nil || len(newLeases) < 1 || newLeases[0].Epoch <= leases[0].Epoch {
			t.Fatal(newLeases, err)
		}
		if err := db.Publish(ctx, newLeases[0], v); err != nil {
			t.Fatal(err)
		}
		if err := db.Invalidate(ctx, initial[0]); !errors.Is(err, inventory.ErrFenced) {
			t.Fatal("expired release", err)
		}
	})
}

func TestInventoryLegacyAcquisitionRace(t *testing.T) {
	runStoreContract(t, true, func(t *testing.T, s *Store) {
		ctx, db := t.Context(), s.Inventory()
		for _, uid := range []string{"c1", "c2", "c3"} {
			var wg sync.WaitGroup
			var legacy inventory.Lease
			var assigned []inventory.Lease
			var oldErr, newErr error
			wg.Go(func() { legacy, oldErr = db.Acquire(ctx, uid, "legacy") })
			wg.Go(func() {
				assigned, newErr = db.Rebalance(ctx, inventory.Collector{ID: "new", Capacity: 1, Clusters: []string{uid}})
			})
			wg.Wait()
			if oldErr != nil && !errors.Is(oldErr, inventory.ErrFenced) {
				t.Fatal(oldErr)
			}
			if newErr != nil && !errors.Is(newErr, inventory.ErrFenced) {
				t.Fatal(newErr)
			}
			if oldErr == nil && len(assigned) > 0 && legacy.Epoch == assigned[0].Epoch {
				t.Fatal("same epoch acquired by different owners", legacy, assigned)
			}
			if oldErr != nil && len(assigned) == 0 {
				t.Fatal("no live owner", oldErr, newErr)
			}
		}
	})
}

func TestInventoryUpgradeDoesNotTrustLegacyWatermarks(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir() + "/inventory.db"
	old, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	old.SetMaxOpenConns(1)
	versions, err := sqliteMigrations()
	if err != nil {
		t.Fatal(err)
	}
	idx := slices.IndexFunc(versions, func(v sqliteVersion) bool { return v.version == "0057_inventory" })
	if idx < 0 {
		t.Fatal("inventory migration missing")
	}
	legacy := &Store{db: old, d: SQLite}
	if err := legacy.tx(ctx, func(tx *sql.Tx) error { return applySQLitePlan(ctx, tx, versions[:idx+1]) }); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Microsecond).Add(-time.Second)
	view := inventory.NewIndex().View()
	view.NodesAt = inventory.Watermark{Version: "node", At: now}
	view.PodsAt = inventory.Watermark{Version: "pod", At: now}
	raw, err := json.Marshal(view)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := old.ExecContext(ctx, "INSERT INTO inventory_owners VALUES('east','legacy',7,?)", now.Add(inventory.LeaseTTL).UnixMicro()); err != nil {
		t.Fatal(err)
	}
	if _, err := old.ExecContext(ctx, "INSERT INTO inventory_snapshots VALUES('east',7,?,?,?)", now.UnixMicro(), hashInventory(raw), string(raw)); err != nil {
		t.Fatal(err)
	}
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	s, err := OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	store := s.Inventory()
	if _, _, err := store.Current(ctx, "east"); !errors.Is(err, inventory.ErrIncomplete) {
		t.Fatal("legacy readiness", err)
	}
	if err := store.Check(ctx, "east", 7, now); !errors.Is(err, inventory.ErrFenced) {
		t.Fatal("legacy dispatch", err)
	}
	leases, err := store.Rebalance(ctx, inventory.Collector{ID: "replacement", Capacity: 1, Clusters: []string{"east"}})
	if err != nil || len(leases) != 1 || leases[0].Epoch != 8 {
		t.Fatal(leases, err)
	}
	if err := store.Publish(ctx, leases[0], view); err != nil {
		t.Fatal(err)
	}
	if err := store.Check(ctx, "east", 8, now); err != nil {
		t.Fatal(err)
	}
}
