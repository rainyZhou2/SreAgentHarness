package sre

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/capability"
)

func TestServingScaleCostPrecision(t *testing.T) {
	for _, tc := range []struct {
		usd          float64
		price, limit int64
	}{
		{0.29, 290_000, 290_000},
		{0.0000001, 1, 0},
		{1.2345678, 1_234_568, 1_234_567},
	} {
		price, err := usdMicros(tc.usd, true)
		if err != nil || price != tc.price {
			t.Fatalf("price %v: %d %v", tc.usd, price, err)
		}
		limit, err := usdMicros(tc.usd, false)
		if err != nil || limit != tc.limit {
			t.Fatalf("limit %v: %d %v", tc.usd, limit, err)
		}
	}
	for _, invalid := range []float64{-1, math.Inf(1), math.NaN(), math.MaxFloat64} {
		if _, err := usdMicros(invalid, true); err == nil {
			t.Fatalf("accepted invalid cost %v", invalid)
		}
	}
}

// TestCounterexampleB_PerNodeGPUCapacityAlignment verifies §6.3 Counterexample B:
// Node A matches the Deployment nodeSelector and has 8 Kubernetes-schedulable GPUs,
// while Node B does not match the selector. If DCGM reports 0 idle GPUs on A and
// 8 idle GPUs on B, global min(8, 8) would overestimate 8 GPUs, whereas the
// co-located per-node intersection is 0 and must refuse preflight.
func TestCounterexampleB_PerNodeGPUCapacityAlignment(t *testing.T) {
	nodesJSON := `{"items":[` +
		`{"metadata":{"name":"node-a","uid":"uid-a","labels":{"sre-harness.io/pool":"prefill"}},"status":{"allocatable":{"pods":"32","nvidia.com/gpu":"8"},"conditions":[{"type":"Ready","status":"True"}]}},` +
		`{"metadata":{"name":"node-b","uid":"uid-b","labels":{"sre-harness.io/pool":"other"}},"status":{"allocatable":{"pods":"32","nvidia.com/gpu":"8"},"conditions":[{"type":"Ready","status":"True"}]}}` +
		`]}`
	depJSON := `{"metadata":{"name":"pool","namespace":"prod","uid":"dep-1","generation":3,"resourceVersion":"9","annotations":{"sre-harness.io/replica-owner":"sre-harness"}},` +
		`"spec":{"replicas":1,"template":{"spec":{"nodeSelector":{"sre-harness.io/pool":"prefill"},"containers":[{"name":"app","image":"vllm:1","resources":{"limits":{"nvidia.com/gpu":8}}}]}}},` +
		`"status":{"observedGeneration":3,"replicas":1,"updatedReplicas":1,"availableReplicas":1}}`

	k := actionKube(t, false, func(r *http.Request) (*http.Response, error) {
		switch r.URL.Path {
		case "/api/v1/namespaces/kube-system":
			return kubeResponse(200, `{"metadata":{"uid":"cluster-1"}}`)
		case "/api/v1/nodes":
			return kubeResponse(200, nodesJSON)
		case "/api/v1/pods":
			// Existing 1 replica is not on node-a (e.g. node-c or node-a had 16; here 0 pods on node-a so node-a has 8 schedulable).
			return kubeResponse(200, `{"items":[]}`)
		case "/apis/autoscaling/v2/namespaces/prod/horizontalpodautoscalers":
			return kubeResponse(200, `{"items":[]}`)
		case "/apis/apps/v1/namespaces/prod/deployments/pool":
			return kubeResponse(200, depJSON)
		}
		return kubeResponse(404, `{}`)
	})

	idleHost := "node-b" // Counterexample B: 8 idle GPUs are on ineligible node-b, 0 on node-a.
	idleCount := 8
	promClient, err := capability.NewClient(capability.HTTPConfig{
		URL: "http://prom.test",
		HTTP: &http.Client{Transport: kubeRoundTrip(func(r *http.Request) (*http.Response, error) {
			q := r.URL.Query().Get("query")
			switch {
			case q == "min(timestamp(DCGM_FI_DEV_GPU_UTIL))":
				return kubeResponse(200, fmt.Sprintf(`{"status":"success","data":{"resultType":"vector","result":[{"value":[1,"%d"]}]}}`, time.Now().Unix()))
			case strings.HasPrefix(q, "count by (Hostname"):
				return kubeResponse(200, fmt.Sprintf(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"Hostname":%q},"value":[1,"%d"]}]}}`, idleHost, idleCount))
			case strings.HasPrefix(q, "count(DCGM_FI_DEV_GPU_UTIL"):
				return kubeResponse(200, fmt.Sprintf(`{"status":"success","data":{"resultType":"vector","result":[{"value":[1,"%d"]}]}}`, idleCount))
			}
			return kubeResponse(200, `{"status":"success","data":{"resultType":"vector","result":[]}}`)
		})},
	})
	if err != nil {
		t.Fatal(err)
	}

	svc := InferenceService{
		Ref:            "service://prod/model",
		GPUsPerReplica: 8,
		Prefill:        &ServingPool{Ref: "deployment://prod/pool", MaxReplicas: 4, MaxStep: 2},
	}
	inf := &inference{
		k:     k.k,
		p:     promAPI{promClient},
		pools: map[string]string{svc.Prefill.Ref: svc.Ref},
		byRef: map[string]InferenceService{svc.Ref: svc},
		order: []string{svc.Ref},
	}
	exec := &servingScale{i: inf, pool: "prefill"}
	p := action.Plan{TargetRef: svc.Prefill.Ref, TargetUID: "dep-1", TargetVersion: "3", Args: json.RawMessage(`{"replicas":2}`)}

	pf, err := exec.Preflight(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	if pf.Allowed {
		t.Fatalf("Counterexample B must be refused when idle GPUs are on ineligible node-b: %+v", pf)
	}
	if len(pf.Reasons) == 0 || !strings.Contains(pf.Reasons[0], "co-located") {
		t.Fatalf("expected co-located refusal reason, got %+v", pf.Reasons)
	}

	// Partial co-location: node-a only has 4 idle GPUs on DCGM while needing 8 per replica -> still 0 whole replicas.
	idleHost, idleCount = "node-a", 4
	pf, err = exec.Preflight(context.Background(), p)
	if err != nil || pf.Allowed {
		t.Fatalf("4 idle GPUs on node-a must not satisfy an 8-GPU replica: pf=%+v err=%v", pf, err)
	}

	// Full co-location: node-a has 8 idle GPUs on DCGM and 8 schedulable on K8s -> allowed with 8 available on uid-a.
	idleHost, idleCount = "node-a", 8
	pf, err = exec.Preflight(context.Background(), p)
	if err != nil || !pf.Allowed || len(pf.Resources) != 1 || pf.Resources[0].Available != 8 || len(pf.Resources[0].Nodes) != 1 || pf.Resources[0].Nodes[0].UID != "uid-a" {
		t.Fatalf("co-located 8 GPUs on node-a must pass: pf=%+v err=%v", pf, err)
	}
}
