//go:build integration

package sre

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/cpkit"
	inv "go-sre-harness/internal/inventory"
	"go-sre-harness/internal/plugin"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/store/cpsql/pgdriver"
	"go-sre-harness/migrations"
)

func TestInventoryLiveTakeover(t *testing.T) {
	uid := os.Getenv("HARNESS_INVENTORY_TEST_UID")
	if uid == "" {
		t.Skip("requires dedicated read-only Kubernetes credentials and isolated test PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Second)
	defer cancel()
	dsn := os.Getenv("HARNESS_PG_TEST_URL")
	if dsn == "" {
		t.Fatal("missing HARNESS_PG_TEST_URL")
	}
	schema := os.Getenv("HARNESS_INVENTORY_CHILD_SCHEMA")
	if schema == "" {
		schema = "handoff_" + cpkit.NewID()
		admin, err := pgxpool.New(ctx, dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer admin.Close()
		name := pgx.Identifier{schema}.Sanitize()
		if _, err := admin.Exec(ctx, "CREATE SCHEMA "+name); err != nil {
			t.Fatal(err)
		}
		defer func() {
			cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
			defer stop()
			if _, err := admin.Exec(cleanup, "DROP SCHEMA "+name+" CASCADE"); err != nil {
				t.Error(err)
			}
		}()
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	db := cpsql.OpenPostgres(pgdriver.Wrap(pool))
	defer db.Close()
	if child := os.Getenv("HARNESS_INVENTORY_CHILD"); child != "" {
		weight, token := 1, os.Getenv("HARNESS_KUBE_TEST_TOKEN_FILE")
		if child == "b" {
			weight, token = 4, os.Getenv("HARNESS_KUBE_TEST_TOKEN_FILE_B")
		}
		h := plugin.NewHost("test", nil)
		h.Provide("inventory", db.Inventory())
		source := capability.HTTPConfig{URL: os.Getenv("HARNESS_KUBE_TEST_URL"), TokenFile: token, CAFile: os.Getenv("HARNESS_KUBE_TEST_CA_FILE")}
		settings := &InventoryConfig{Mode: inventoryEnforce, ClusterUID: uid, Source: &source, CapacityWeight: &weight}
		a, err := configureInventory(h, Config{Tenant: "test", Kubernetes: &KubernetesConfig{}, AIInfra: &AIInfraConfig{Inventory: settings, Inference: []InferenceService{{}}}})
		if err != nil {
			t.Fatal(err)
		}
		t.Fatal(a.run(ctx))
	}
	if err := migrations.Apply(ctx, pool); err != nil {
		t.Fatal(err)
	}
	start := func(id string) func() {
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestInventoryLiveTakeover$", "-test.v")
		cmd.Env = append(os.Environ(), "HARNESS_INVENTORY_CHILD="+id, "HARNESS_INVENTORY_CHILD_SCHEMA="+schema)
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		return func() {
			if cmd.ProcessState != nil {
				return
			}
			if err := cmd.Process.Kill(); err != nil {
				t.Error(err)
			}
			if err := cmd.Wait(); err == nil || cmd.ProcessState.Success() {
				t.Error("replica did not crash")
			}
		}
	}
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	wait := func(label string, ready func() bool) {
		t.Helper()
		for !ready() {
			select {
			case <-ctx.Done():
				t.Fatal("timeout", label)
			case <-tick.C:
			}
		}
	}
	store := db.Inventory()
	stopA := start("a")
	defer stopA()
	var old, newOwner string
	var epoch int64
	var initial inv.View
	wait("initial view", func() bool {
		initial, epoch, err = store.Current(ctx, uid)
		return err == nil && len(initial.Nodes) > 0
	})
	if err := pool.QueryRow(ctx, "SELECT owner_id FROM inventory_owners WHERE cluster_uid=$1", uid).Scan(&old); err != nil {
		t.Fatal(err)
	}
	t.Logf("ready epoch=%d nodes=%d occupied_nodes=%d as_of=%s", epoch, len(initial.Nodes), len(initial.Occupied), initial.AsOf())
	wait("both watermarks advanced under the same owner", func() bool {
		v, current, e := store.Current(ctx, uid)
		if e != nil || current != epoch {
			t.Fatal("owner lost before warmup", current, e)
		}
		if !v.NodesAt.At.After(initial.NodesAt.At) || !v.PodsAt.At.After(initial.PodsAt.At) {
			return false
		}
		t.Logf("both watermarks advanced epoch=%d as_of=%s", current, v.AsOf())
		initial = v
		return true
	})
	stopB := start("b")
	defer stopB()
	wait("warmup", func() bool {
		if err := pool.QueryRow(ctx, "SELECT candidate_id FROM inventory_owners WHERE cluster_uid=$1", uid).Scan(&newOwner); err != nil {
			t.Fatal(err)
		}
		return newOwner != "" && newOwner != old
	})
	if err := store.Check(ctx, uid, epoch, initial.AsOf()); err != nil {
		t.Fatal("owner lost during warmup", err)
	}
	t.Log("incumbent still valid during warmup")
	var second inv.View
	var promoted int64
	wait("handoff", func() bool {
		second, promoted, err = store.Current(ctx, uid)
		if err != nil {
			t.Fatal("unavailable during handoff", err)
		}
		return promoted > epoch
	})
	oldLease := inv.Lease{Owner: old, Epoch: epoch, ClusterUID: uid}
	if err := store.Publish(ctx, oldLease, initial); !errors.Is(err, inv.ErrFenced) {
		t.Fatal("old publish", err)
	}
	if err := store.Invalidate(ctx, oldLease); !errors.Is(err, inv.ErrFenced) {
		t.Fatal("old release", err)
	}
	if err := store.Check(ctx, uid, epoch, initial.AsOf()); !errors.Is(err, inv.ErrFenced) {
		t.Fatal("old dispatch", err)
	}
	if err := store.Check(ctx, uid, promoted, second.AsOf()); err != nil {
		t.Fatal("new dispatch", err)
	}
	t.Logf("promoted epoch=%d as_of=%s previous publish, release and dispatch fenced", promoted, second.AsOf())
	stopB()
	crash := time.Now()
	wait("expiry", func() bool {
		_, _, err := store.Current(ctx, uid)
		return errors.Is(err, inv.ErrIncomplete)
	})
	if err := store.Check(ctx, uid, promoted, second.AsOf()); !errors.Is(err, inv.ErrFenced) {
		t.Fatal("dispatch without live owner", err)
	}
	t.Logf("SIGKILL to blocked view %s", time.Since(crash))
	wait("automatic recovery", func() bool {
		current, restored, err := store.Current(ctx, uid)
		if err != nil || restored <= promoted {
			return false
		}
		var owner string
		if err := pool.QueryRow(ctx, "SELECT owner_id FROM inventory_owners WHERE cluster_uid=$1", uid).Scan(&owner); err != nil || owner != old {
			t.Fatal("unexpected recovery owner", err)
		}
		if err := store.Check(ctx, uid, restored, current.AsOf()); err != nil {
			t.Fatal(err)
		}
		t.Logf("recovered epoch=%d nodes=%d as_of=%s SIGKILL to ready %s", restored, len(current.Nodes), current.AsOf(), time.Since(crash))
		return true
	})
}
