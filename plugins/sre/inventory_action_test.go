package sre

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/capability"
	inv "go-sre-harness/internal/inventory"
	"go-sre-harness/internal/obs"
	"go-sre-harness/internal/plugin"
	"go-sre-harness/internal/quota"
	"go-sre-harness/internal/store/cpsql"
)

func TestInventoryScaleUsesFencedPoolOnly(t *testing.T) {
	ctx := t.Context()
	db, err := cpsql.OpenSQLite(t.TempDir() + "/cp.db")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	store := db.Inventory()
	l, err := store.Acquire(ctx, "cluster-east", "source")
	if err != nil {
		t.Fatal(err)
	}
	idx := inv.NewIndex()
	var nodes v1.NodeList
	if err := json.Unmarshal([]byte(gpuFixture("/api/v1/nodes")), &nodes); err != nil {
		t.Fatal(err)
	}
	nodes.Items[0].ResourceVersion = "n"
	if err := idx.Node("ADDED", &nodes.Items[0]); err != nil {
		t.Fatal(err)
	}
	publish := func(lease inv.Lease) {
		t.Helper()
		v := idx.View()
		now := time.Now().UTC().Add(-time.Second)
		v.NodesAt, v.PodsAt = inv.Watermark{Version: "n", At: now}, inv.Watermark{Version: "p", At: now}
		if err := store.Publish(ctx, lease, v); err != nil {
			t.Fatal(err)
		}
	}
	var writes, lists int
	var scaleIn bool
	k := actionKube(t, false, func(r *http.Request) (*http.Response, error) {
		if r.Method != http.MethodGet {
			writes++
		}
		switch r.URL.Path {
		case "/api/v1/nodes", "/api/v1/pods":
			lists++
			return kubeResponse(403, "forbidden")
		case "/apis/apps/v1/namespaces/prod/replicasets":
			return kubeResponse(200, `{"items":[{"metadata":{"name":"rs","uid":"rs","namespace":"prod","ownerReferences":[{"kind":"Deployment","uid":"dep-1","name":"pool","controller":true}]}}]}`)
		case "/api/v1/namespaces/prod/pods":
			return kubeResponse(200, `{"items":[{"metadata":{"namespace":"prod","uid":"old","name":"pod","ownerReferences":[{"kind":"ReplicaSet","uid":"rs","name":"rs","controller":true}]}}]}`)
		}
		if data := gpuFixture(r.URL.Path); data != "" {
			return kubeResponse(200, data)
		}
		if scaleIn {
			return kubeResponse(200, `{"metadata":{"name":"pool","namespace":"prod","uid":"dep-1","generation":3,"resourceVersion":"v","annotations":{"sre-harness.io/replica-owner":"sre-harness"}},"spec":{"replicas":2},"status":{"observedGeneration":3,"replicas":2,"updatedReplicas":2,"availableReplicas":2}}`)
		}
		return kubeResponse(200, `{"metadata":{"name":"pool","namespace":"prod","uid":"dep-1","generation":3,"resourceVersion":"v","annotations":{"sre-harness.io/replica-owner":"sre-harness"}},"spec":{"replicas":1,"template":{"spec":{"containers":[{"name":"app","resources":{"limits":{"nvidia.com/gpu":2}}}]}}},"status":{"observedGeneration":3,"replicas":1,"updatedReplicas":1,"availableReplicas":1}}`)
	})
	prom, err := capability.NewClient(capability.HTTPConfig{URL: "http://prom.test", HTTP: &http.Client{Transport: kubeRoundTrip(func(r *http.Request) (*http.Response, error) {
		if strings.Contains(r.URL.Query().Get("query"), "DCGM") {
			b, err := json.Marshal(gpuTestResponse(r, 8))
			if err != nil {
				return nil, err
			}
			return kubeResponse(200, string(b))
		}
		queue := "20"
		if scaleIn {
			queue = "0"
		}
		return kubeResponse(200, fmt.Sprintf(`{"status":"success","data":{"resultType":"vector","result":[{"value":[%s,"%s"]}]}}`, r.URL.Query().Get("time"), queue))
	})}})
	if err != nil {
		t.Fatal(err)
	}
	svc := InferenceService{Engine: "vllm", QueueLimit: 16, Ref: "service://prod/model", GPUsPerReplica: 2, Prefill: &ServingPool{Selector: `role="prefill"`, Ref: "deployment://prod/pool", MaxReplicas: 3, MaxStep: 2}}
	pools := map[string]string{svc.Prefill.Ref: svc.Ref}
	access := &inventoryAccess{mode: inventoryEnforce, reader: inv.Reader{Store: store, TenantID: "t", ClusterUID: l.ClusterUID, Pools: pools}}
	exec := &servingScale{i: &inference{inventory: access, k: k.k, p: promAPI{prom}, pools: pools, byRef: map[string]InferenceService{svc.Ref: svc}}, pool: "prefill"}
	plan := action.Plan{TenantID: "t", PolicyVersion: "1", TargetRef: svc.Prefill.Ref, TargetUID: "dep-1", TargetVersion: "3", Args: json.RawMessage(`{"replicas":2}`)}
	if pf, err := exec.Preflight(ctx, plan); err != nil || pf.Allowed || lists != 0 {
		t.Fatalf("cold fallback %+v %v lists %d", pf, err, lists)
	}
	down := plan
	down.Args = json.RawMessage(`{"replicas":1}`)
	scaleIn = true
	if pf, err := exec.Preflight(ctx, down); err != nil || pf.Allowed {
		t.Fatalf("scale-in allowed without live inventory: %+v %v", pf, err)
	}
	publish(l)
	downPF, err := exec.Preflight(ctx, down)
	if err != nil || !downPF.Allowed || downPF.ResolvedEffectHash == "" || len(downPF.Resources) != 0 {
		t.Fatalf("scale-in preflight %+v %v", downPF, err)
	}
	down.ResolvedEffectHash = downPF.ResolvedEffectHash
	scaleIn = false
	pf, err := exec.Preflight(ctx, plan)
	if err != nil || !pf.Allowed || len(pf.Resources) != 1 || pf.Resources[0].InventoryEpoch != l.Epoch || len(pf.EvidenceRefs) < 2 || lists != 0 {
		t.Fatalf("indexed fit %+v %v lists %d", pf, err, lists)
	}
	plan.Resources, err = quota.Demands(pf.Resources)
	if err != nil {
		t.Fatal(err)
	}
	plan.ResolvedEffectHash = pf.ResolvedEffectHash
	unauthorized := plan
	unauthorized.TenantID = "other"
	if pf, err := exec.Preflight(ctx, unauthorized); err != nil || pf.Allowed {
		t.Fatalf("cross tenant %+v %v", pf, err)
	}
	if err := store.Invalidate(ctx, l); err != nil {
		t.Fatal(err)
	}
	next, err := store.Acquire(ctx, l.ClusterUID, "new")
	if err != nil {
		t.Fatal(err)
	}
	publish(next)
	scaleIn = true
	if _, err := exec.Execute(ctx, down, "key"); !errors.Is(err, action.ErrNotApplied) || writes != 0 {
		t.Fatalf("stale scale-in wrote: %v writes %d", err, writes)
	}
	scaleIn = false
	if _, err := exec.Execute(ctx, plan, "key"); !errors.Is(err, action.ErrNotApplied) || writes != 0 || lists != 0 {
		t.Fatalf("stale epoch wrote: %v writes %d lists %d", err, writes, lists)
	}
}

func TestInventoryPluginRequestsScopedService(t *testing.T) {
	ctx := t.Context()
	db, err := cpsql.OpenSQLite(t.TempDir() + "/cp.db")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	h := plugin.NewHost("local", nil)
	h.Metrics = obs.NewMetrics()
	h.Provide("inventory", db.Inventory())
	cfg := json.RawMessage(`{"tenant":"t","kubernetes":{"url":"https://kube.test","namespaces":["prod"]},"ai_infra":{"prometheus":{"url":"https://prom.test"},"inventory":{"mode":"enforce","cluster_uid":"east","source":{"url":"https://kube.test","token_env":"INVENTORY_TOKEN"}},"inference":[{"ref":"service://prod/model","engine":"vllm","selector":"app=\"model\"","ttft_slo_seconds":1,"gpus_per_replica":1,"prefill":{"ref":"deployment://prod/pool","selector":"role=\"prefill\"","min_replicas":1,"max_replicas":5,"max_step":1}}]}}`)
	ext, err := plugin.Build(ctx, plugin.WorkExt, h, plugin.Spec{Name: "sre", Config: cfg})
	if err != nil {
		t.Fatal(err)
	}
	set, ok := ext.(*inventorySet)
	if !ok || set.access.reader.Pools["deployment://prod/pool"] != "service://prod/model" {
		t.Fatal("missing runtime wiring")
	}
	var metrics strings.Builder
	h.Metrics.Reg.Write(ctx, &metrics)
	if !strings.Contains(metrics.String(), `harness_inventory_incomplete_clusters{shard="0"} 1`) {
		t.Fatal("cold snapshot not exposed")
	}
}
