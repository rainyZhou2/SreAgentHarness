package sre

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/capability"
	inv "go-sre-harness/internal/inventory"
	"go-sre-harness/internal/quota"
	"go-sre-harness/internal/store/cpsql"
	"k8s.io/apimachinery/pkg/api/resource"
)

func TestServingCollectRolloutRequiresCurrentOwnerContainerAndEvidence(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	t0 := now.Add(-4 * time.Minute)
	receipt := scaleReceipt{Generation: 1, ResourceVersion: "rv", IssuedAt: t0.Unix(), UID: "dep", Before: 1, After: 2, EffectKey: "op", ClusterUID: "cluster-east", Device: "nvidia.com/gpu", PerReplica: 1}
	controller := true
	pod := func(name, uid, owner string, created time.Time) v1.Pod {
		return v1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "prod", UID: types.UID(uid), CreationTimestamp: metav1.NewTime(created),
				OwnerReferences: []metav1.OwnerReference{{Name: owner, UID: types.UID(owner), Kind: "ReplicaSet", Controller: &controller}}},
			Spec: v1.PodSpec{NodeName: "gpu-node"},
			Status: v1.PodStatus{ContainerStatuses: []v1.ContainerStatus{{Name: "engine", ContainerID: "ctr", Ready: true, State: v1.ContainerState{Running: &v1.ContainerStateRunning{StartedAt: metav1.NewTime(created.Add(3 * time.Second))}}}},
				Conditions: []v1.PodCondition{
					{Type: v1.PodScheduled, Status: v1.ConditionTrue, LastTransitionTime: metav1.NewTime(created.Add(time.Second))},
					{Type: v1.PodReady, Status: v1.ConditionTrue, LastTransitionTime: metav1.NewTime(created.Add(10 * time.Second))},
				}},
		}
	}
	pods := []v1.Pod{pod("pool-old", "old", "rs", t0.Add(-time.Hour)), pod("pool-new", "new", "rs", t0.Add(time.Second)), pod("pool-copy-extra", "other", "wrong", t0.Add(2*time.Second))}
	receipt.PodSetHash = podSetHash(pods[:1])
	var fault string
	k := actionKube(t, false, func(r *http.Request) (*http.Response, error) {
		switch r.URL.Path {
		case "/apis/apps/v1/namespaces/prod/deployments/pool":
			stamp, err := json.Marshal(receipt)
			if err != nil {
				return nil, err
			}
			return kubeResponse(200, fmt.Sprintf(`{"metadata":{"name":"pool","namespace":"prod","uid":"dep","generation":2,"resourceVersion":"now","annotations":{"sre-harness.io/effect-key":"op","sre-harness.io/scale-receipt":%q}},"spec":{"replicas":2},"status":{"observedGeneration":2,"replicas":2,"updatedReplicas":2,"availableReplicas":2}}`, stamp))
		case "/apis/apps/v1/namespaces/prod/replicasets":
			return kubeResponse(200, `{"items":[{"metadata":{"namespace":"prod","name":"rs","uid":"rs","ownerReferences":[{"kind":"Deployment","name":"pool","uid":"dep","controller":true}]}}]}`)
		case "/api/v1/namespaces/prod/pods":
			data, err := json.Marshal(map[string]any{"items": pods})
			if err != nil {
				return nil, err
			}
			return kubeResponse(200, string(data))
		}
		return kubeResponse(200, gpuFixture(r.URL.Path))
	})
	prom, err := capability.NewClient(capability.HTTPConfig{URL: "http://prom.test", HTTP: &http.Client{Transport: kubeRoundTrip(func(r *http.Request) (*http.Response, error) {
		q := r.URL.Query().Get("query")
		at := r.URL.Query().Get("time")
		var result []any
		switch {
		case strings.Contains(q, "DCGM_FI_DEV_GPU_UTIL"):
			result = append(result, map[string]any{"metric": map[string]string{"Hostname": "gpu-node", "node_uid": "gpu-uid", "cluster_uid": "cluster-east", "namespace": "prod", "pod": "pool-new", "pod_uid": "new", "container_id": "ctr", "UUID": "GPU-12345", "gpu": "0", "allocation": "allocated", "health": "healthy"}, "value": []any{json.Number(at), at}})
		case strings.Contains(q, "test_lifecycle"):
			if fault == "missing" {
				return kubeResponse(503, `{}`)
			}
			metrics := map[string]int64{"model_loaded_at": t0.Unix() + 20, "model_probed_at": t0.Unix() + 24, "first_kv_handoff_at": t0.Unix() + 30, "stable_at": t0.Unix() + 100, "traffic_from": t0.Unix() + 4, "traffic_through": now.Unix(), "routed_requests": 3, "served_requests": 3, "timed_out_requests": 0}
			if fault == "no-probe" {
				delete(metrics, "model_probed_at")
			}
			if fault == "before-probe" {
				metrics["first_kv_handoff_at"] = t0.Unix() + 21
			}
			if fault == "zero" || fault == "delayed" {
				delete(metrics, "first_kv_handoff_at")
				delete(metrics, "stable_at")
				metrics["routed_requests"], metrics["served_requests"] = 0, 0
				if fault == "delayed" {
					metrics["traffic_through"] = t0.Unix() + 100
				}
			}
			for field, v := range metrics {
				labels := map[string]string{"namespace": "prod", "cluster_uid": "cluster-east", "deployment_uid": "dep", "pool": "prefill", "pod_uid": "new", "container_id": "ctr", "field": field}
				if fault == "restart" {
					labels["container_id"] = "previous"
				}
				result = append(result, map[string]any{"metric": labels, "value": []any{json.Number(at), fmt.Sprint(v)}})
			}
		}
		data, err := json.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": "vector", "result": result}})
		if err != nil {
			return nil, err
		}
		return kubeResponse(200, string(data))
	})}})
	if err != nil {
		t.Fatal(err)
	}
	svc := InferenceService{Ref: "service://prod/model", Metrics: map[string]string{"replica_lifecycle": "test_lifecycle"}}
	a := &servingScale{pool: "prefill", i: &inference{k: k.k, p: promAPI{prom}, byRef: map[string]InferenceService{svc.Ref: svc}, pools: map[string]string{"deployment://prod/pool": svc.Ref}}}
	for scenario, want := range map[string]string{"complete": "healthy", "before-probe": "insufficient_evidence", "no-probe": "insufficient_evidence", "restart": "insufficient_evidence", "missing": "insufficient_evidence", "delayed": "insufficient_evidence", "zero": "no_traffic_routed"} {
		fault = scenario
		rep := a.collectReplicaRollout(t.Context(), "prod", "pool", receipt)
		if rep == nil || len(rep.Replicas) != 1 || rep.Replicas[0].PodUID != "new" || rep.Replicas[0].FailureClass != want {
			t.Errorf("%s: %+v", scenario, rep)
			continue
		}
		data, err := json.Marshal(rep.Replicas[0])
		if err != nil {
			t.Fatal(err)
		}
		if scenario == "zero" && !strings.Contains(string(data), `"routed_requests":0`) {
			t.Error("zero routing not preserved in report")
		}
		if scenario == "missing" && strings.Contains(string(data), `"routed_requests"`) {
			t.Error("unknown routing recorded as measured")
		}
		if scenario == "complete" && !strings.Contains(string(data), `"served_requests":3`) {
			t.Error("served requests not preserved in report")
		}
	}

	fault = ""
	ctx := t.Context()
	db, err := cpsql.OpenSQLite(t.TempDir() + "/control.db")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	store := db.Inventory()
	lease, err := store.Acquire(ctx, "cluster-east", "source")
	if err != nil {
		t.Fatal(err)
	}
	idx := inv.NewIndex()
	n := v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "gpu-node", UID: "gpu-uid", ResourceVersion: "n"}}
	if err := idx.Node("ADDED", &n); err != nil {
		t.Fatal(err)
	}
	a.i.inventory = &inventoryAccess{mode: inventoryEnforce, reader: inv.Reader{Store: store, ClusterUID: "cluster-east", TenantID: "t", Pools: a.i.pools}}
	plan := action.Plan{TenantID: "t", EffectKey: "op", TargetRef: "deployment://prod/pool", TargetUID: "dep", TargetVersion: "1", Args: json.RawMessage(`{"replicas":2}`), Resources: []quota.Demand{{InventoryEpoch: lease.Epoch, Resource: quota.ResourceGPU, Cluster: lease.ClusterUID, Device: "nvidia.com/gpu", Units: 1, PerReplica: 1}}}
	for _, reflected := range []bool{false, true} {
		if reflected {
			pods[1].ResourceVersion = "p"
			pods[1].Spec.Containers = []v1.Container{{Name: "engine", Resources: v1.ResourceRequirements{Limits: v1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}}}}
			if err := idx.Pod("ADDED", &pods[1]); err != nil {
				t.Fatal(err)
			}
		}
		view := idx.View()
		asOf := now.Add(-time.Second)
		if reflected {
			asOf = now
		}
		view.NodesAt, view.PodsAt = inv.Watermark{Version: "n", At: asOf}, inv.Watermark{Version: "p", At: asOf}
		if err := store.Publish(ctx, lease, view); err != nil {
			t.Fatal(err)
		}
		result, err := a.Inspect(ctx, plan)
		if err != nil || result.Ready == nil || *result.Ready != reflected || reflected != (len(result.Bindings) == 1) {
			t.Fatalf("reflected=%t ready=%v bindings=%+v err=%v", reflected, result.Ready, result.Bindings, err)
		}
		if reflected && (result.Bindings[0].PodUID != "new" || result.Bindings[0].Instance != "gpu-12345" || result.Bindings[0].Generation != "2") {
			t.Fatalf("binding=%+v", result.Bindings)
		}
	}
}
