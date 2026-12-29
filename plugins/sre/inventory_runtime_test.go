package sre

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"go-sre-harness/internal/capability"
	inv "go-sre-harness/internal/inventory"
	"go-sre-harness/internal/obs"
	"go-sre-harness/internal/plugin"
	"go-sre-harness/internal/store/cpsql"
)

func TestInventoryCollectorScopes(t *testing.T) {
	db, err := cpsql.OpenSQLite(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	h := plugin.NewHost("local", nil)
	h.Provide("inventory", db.Inventory())
	for _, test := range []struct {
		weight     int
		uid, token string
		valid      bool
	}{
		{5, " ", "WEST", false}, {5, "west", "WEST", true}, {0, "west", "WEST", false}, {1, "east", "WEST", false}, {1, "west", "WRITE", false}, {10001, "west", "WEST", false},
	} {
		var cfg Config
		raw := fmt.Sprintf(`{"tenant":"tenant","kubernetes":{"url":"https://kube.test","token_env":"WRITE"},"ai_infra":{"inventory":{"mode":"enforce","cluster_uid":"east","capacity_weight":%d,"source":{"url":"https://east.test","token_env":"EAST"},"additional_sources":[{"cluster_uid":%q,"source":{"url":"https://west.test","token_env":%q}}]},"inference":[{}]}}`, test.weight, test.uid, test.token)
		if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
			t.Fatal(err)
		}
		a, err := configureInventory(h, cfg)
		if (err == nil) != test.valid || err == nil && (len(a.sources) != 2 || a.capacity != 5 || a.reader.ClusterUID != "east") {
			t.Fatalf("%v %+v %v", test, a, err)
		}
	}
}

type publicationMonitor struct {
	inv.Store
	published chan inv.Lease
	once      sync.Once
}

func (m *publicationMonitor) Publish(ctx context.Context, l inv.Lease, v inv.View) error {
	err := m.Store.Publish(ctx, l, v)
	if err == nil {
		m.once.Do(func() { m.published <- l })
	}
	return err
}

func (m *publicationMonitor) wait(ctx context.Context, t *testing.T) inv.Lease {
	t.Helper()
	select {
	case l := <-m.published:
		return l
	case <-ctx.Done():
		t.Fatal("no publication", ctx.Err())
		return inv.Lease{}
	}
}

func TestInventoryCollectorLiveHandoff(t *testing.T) {
	db, err := cpsql.OpenSQLite(t.TempDir() + "/cp.db")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	warming := make(chan struct{})
	resume := make(chan struct{})
	var block sync.Once
	api := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Error("unexpected write")
			http.Error(w, "unexpected", http.StatusForbidden)
			return
		}
		if r.URL.Path == "/api/v1/namespaces/kube-system" {
			fmt.Fprint(w, `{"metadata":{"uid":"east"}}`)
			return
		}
		if r.Header.Get("Authorization") == "Bearer b" {
			block.Do(func() {
				close(warming)
				select {
				case <-resume:
				case <-r.Context().Done():
				}
			})
		}
		if r.URL.Query().Get("watch") == "true" {
			fmt.Fprint(w, `{"type":"BOOKMARK","object":{"metadata":{"resourceVersion":"rv"}}}`)
			return
		}
		fmt.Fprint(w, `{"metadata":{"resourceVersion":"rv"},"items":[]}`)
	}))
	defer api.Close()
	t.Setenv("INVENTORY_A", "a")
	t.Setenv("INVENTORY_B", "b")
	metrics := obs.NewMetrics()
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	start := func(token string, capacity int) *publicationMonitor {
		monitor := &publicationMonitor{Store: db.Inventory(), published: make(chan inv.Lease, 1)}
		h := plugin.NewHost("local", nil)
		h.Provide("inventory", monitor)
		if capacity == 4 {
			h.Metrics = metrics
		}
		cfg := Config{Tenant: "tenant", Kubernetes: &KubernetesConfig{}, AIInfra: &AIInfraConfig{Inference: []InferenceService{{}}, Inventory: &InventoryConfig{Mode: inventoryEnforce, ClusterUID: "east", CapacityWeight: &capacity, Source: &capability.HTTPConfig{URL: api.URL, HTTP: api.Client(), TokenEnv: token}}}}
		a, err := configureInventory(h, cfg)
		if err != nil {
			t.Fatal(err)
		}
		wg.Go(func() {
			if err := a.run(ctx); !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
				t.Error(err)
			}
		})
		return monitor
	}
	a := start("INVENTORY_A", 1).wait(ctx, t)
	b := start("INVENTORY_B", 4)
	select {
	case <-warming:
	case <-ctx.Done():
		t.Fatal("no warmup")
	}
	old, epoch, err := db.Inventory().Current(ctx, "east")
	if err != nil || epoch != a.Epoch {
		t.Fatal(epoch, err)
	}
	close(resume)
	promoted := b.wait(ctx, t)
	if promoted.Epoch <= a.Epoch || promoted.Owner == a.Owner {
		t.Fatal(a, promoted)
	}
	if err := db.Inventory().Check(ctx, "east", a.Epoch, old.AsOf()); !errors.Is(err, inv.ErrFenced) {
		t.Fatal("stale dispatch", err)
	}
	if _, epoch, err := db.Inventory().Current(ctx, "east"); err != nil || epoch != promoted.Epoch {
		t.Fatal(epoch, err)
	}
	var stats strings.Builder
	metrics.Reg.Write(ctx, &stats)
	if !strings.Contains(stats.String(), `harness_inventory_collector_events_total{event="assigned"} 1`) {
		t.Fatal("assignment not reported")
	}
}
