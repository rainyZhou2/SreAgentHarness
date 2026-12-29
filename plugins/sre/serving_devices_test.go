package sre

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/quota"
)

func gpuSamples(at, cluster, node, uid string, idle int) []map[string]any {
	var result []map[string]any
	for j := range 8 {
		labels := map[string]string{"cluster_uid": cluster, "Hostname": node, "node_uid": uid, "UUID": fmt.Sprintf("GPU-%s-%d", uid, j), "gpu": strconv.Itoa(j), "health": "healthy", "allocation": "free"}
		if j >= idle {
			labels["allocation"], labels["pod"] = "allocated", fmt.Sprintf("worker-%d", j)
		}
		result = append(result, map[string]any{"metric": labels, "value": []any{json.Number(at), at}})
	}
	return result
}

func gpuTestResponse(r *http.Request, idle int) map[string]any {
	rows := gpuSamples(r.URL.Query().Get("time"), "cluster-east", "gpu-node", "gpu-uid", idle)
	return map[string]any{"status": "success", "data": map[string]any{"resultType": "vector", "result": rows}}
}

func TestServingScaleRequiresCompleteDeviceInventory(t *testing.T) {
	var fault string
	var writes, fallback int
	const device = "nvidia.com/gpu"
	resource := device
	k := actionKube(t, false, func(r *http.Request) (*http.Response, error) {
		if r.Method != http.MethodGet {
			writes++
		}
		if data := gpuFixture(r.URL.Path); data != "" {
			if strings.HasPrefix(fault, "workload-") && r.URL.Path == "/api/v1/pods" {
				data = `{"items":[{"metadata":{"uid":"job-1"},"spec":{"nodeName":"gpu-node","containers":[{"name":"model","resources":{"limits":{"nvidia.com/gpu":"1"}}}]}}]}`
			}
			return kubeResponse(200, strings.ReplaceAll(data, device, resource))
		}
		return kubeResponse(200, fmt.Sprintf(`{"metadata":{"name":"pool","namespace":"prod","uid":"dep-1","generation":3,"resourceVersion":"9","annotations":{"sre-harness.io/replica-owner":"sre-harness"}},"spec":{"replicas":1,"template":{"spec":{"containers":[{"name":"model","resources":{"limits":{%q:2}}}]}}},"status":{"observedGeneration":3,"replicas":1,"updatedReplicas":1,"availableReplicas":1}}`, resource))
	})
	prom, err := capability.NewClient(capability.HTTPConfig{URL: "http://prom.test", HTTP: &http.Client{Transport: kubeRoundTrip(func(r *http.Request) (*http.Response, error) {
		q, at := r.URL.Query().Get("query"), r.URL.Query().Get("time")
		if strings.Contains(q, "num_requests_waiting") {
			return kubeResponse(200, fmt.Sprintf(`{"status":"success","data":{"resultType":"vector","result":[{"value":[%s,"20"]}]}}`, at))
		}
		if strings.HasPrefix(q, "count(") {
			fallback++
			return kubeResponse(200, `{"status":"success","data":{"resultType":"vector","result":[{"value":[1,"8"]}]}}`)
		}
		if strings.HasPrefix(q, "min(timestamp(") {
			return kubeResponse(200, fmt.Sprintf(`{"status":"success","data":{"resultType":"vector","result":[{"value":[%s,"%s"]}]}}`, at, at))
		}
		rows := gpuSamples(at, "cluster-east", "gpu-node", "gpu-uid", 8)
		if resource != device {
			for j, row := range rows {
				l := row["metric"].(map[string]string)
				l["UUID"], l["gpu"], l["GPU_I_PROFILE"], l["GPU_I_ID"], l["GPU_CI_ID"] = fmt.Sprintf("GPU-card-%d", j/2), strconv.Itoa(j/2), "1g.10gb", strconv.Itoa(j%2), "0"
				l["instance_uuid"], l["layout_generation"] = fmt.Sprintf("MIG-instance-%d", j), "1"
			}
		}
		l := rows[0]["metric"].(map[string]string)
		var warnings []string
		switch fault {
		case "bound-container":
			l["container_id"] = "containerd://app"
		case "workload-wrong":
			l["allocation"], l["pod_uid"] = "allocated", "job-2"
		case "workload-correct":
			l["allocation"], l["pod_uid"] = "allocated", "job-1"
		case "outside-conflict":
			extra := gpuSamples(at, "cluster-east", "other-node", "other-uid", 8)[0]
			extra["metric"].(map[string]string)["UUID"] = l["UUID"]
			rows = append(rows, extra)
		case "unavailable":
			return kubeResponse(503, `{}`)
		case "partial":
			warnings = []string{"partial result"}
		case "empty":
			rows = nil
		case "missing-host":
			delete(l, "Hostname")
		case "ambiguous-host":
			l["node"] = "other"
		case "missing-uuid":
			delete(l, "UUID")
		case "cluster":
			l["cluster_uid"] = "other"
		case "replaced-node":
			l["node_uid"] = "old"
		case "missing-allocation":
			delete(l, "allocation")
		case "missing-health":
			delete(l, "health")
		case "occupied":
			l["pod"] = "running"
		case "conflict":
			l["UUID"] = "GPU-gpu-uid-1"
		case "stale":
			rows[0]["value"] = []any{json.Number(at), "1"}
		case "future":
			rows[0]["value"] = []any{json.Number(at), "9999999999"}
		case "invalid":
			rows[0]["value"] = []any{json.Number(at), "NaN"}
		case "missing-device":
			rows = rows[:7]
		case "replacement":
			l["UUID"] = "GPU-replacement"
		case "duplicate":
			rows = append(rows, rows[0])
		case "reordered":
			slices.Reverse(rows)
		case "missing-layout":
			delete(l, "layout_generation")
		case "wrong-profile":
			l["GPU_I_PROFILE"] = "2g.20gb"
		case "repartition":
			l["layout_generation"] = "2"
			rows[1]["metric"].(map[string]string)["layout_generation"] = "2"
		case "whole-and-slice":
			l["GPU_I_PROFILE"] = "1g.10gb"
		}
		data, err := json.Marshal(map[string]any{"status": "success", "warnings": warnings, "data": map[string]any{"resultType": "vector", "result": rows}})
		if err != nil {
			return nil, err
		}
		return kubeResponse(200, string(data))
	})}})
	if err != nil {
		t.Fatal(err)
	}
	svc := InferenceService{Engine: "vllm", QueueLimit: 16, Ref: "service://prod/model", GPUsPerReplica: 2, Prefill: &ServingPool{Selector: `role="prefill"`, Ref: "deployment://prod/pool", MaxReplicas: 3, MaxStep: 2}}
	exec := &servingScale{i: &inference{k: k.k, p: promAPI{prom}, pools: map[string]string{svc.Prefill.Ref: svc.Ref}, byRef: map[string]InferenceService{svc.Ref: svc}}, pool: "prefill"}
	plan := action.Plan{TargetRef: svc.Prefill.Ref, TargetUID: "dep-1", TargetVersion: "3", Args: json.RawMessage(`{"replicas":2}`)}
	approve := func() action.Plan {
		t.Helper()
		fault = ""
		pf, err := exec.Preflight(t.Context(), plan)
		if err != nil || !pf.Allowed || len(pf.Resources) != 1 || pf.Resources[0].Available != 8 {
			t.Fatalf("approval: %+v %v", pf, err)
		}
		approved := plan
		approved.Resources, err = quota.Demands(pf.Resources)
		if err != nil {
			t.Fatal(err)
		}
		approved.ResolvedEffectHash = pf.ResolvedEffectHash
		return approved
	}
	reject := func(approved action.Plan, faults ...string) {
		t.Helper()
		for _, failure := range faults {
			t.Run(failure, func(t *testing.T) {
				fault = failure
				if pf, err := exec.Preflight(t.Context(), approved); err != nil || pf.Allowed || len(pf.Reasons) == 0 {
					t.Errorf("insufficient evidence should refuse preflight: %+v %v", pf, err)
				}
				if _, err := exec.Execute(t.Context(), approved, "approved"); !errors.Is(err, action.ErrNotApplied) || writes != 0 || fallback != 0 {
					t.Errorf("writes=%d fallback=%d err=%v", writes, fallback, err)
				}
			})
		}
	}
	approved := approve()
	reject(approved, "unavailable", "empty", "bound-container", "partial", "missing-host", "ambiguous-host", "cluster", "replaced-node", "missing-uuid", "missing-allocation", "missing-health", "occupied", "conflict", "stale", "future", "invalid", "missing-device", "replacement", "workload-conflict", "whole-and-slice")
	for _, fault = range []string{"duplicate", "reordered"} {
		pf, err := exec.Preflight(t.Context(), approved)
		if err != nil || !pf.Allowed || pf.ResolvedEffectHash == "" || pf.ResolvedEffectHash != approved.ResolvedEffectHash || pf.Resources[0].PhysicalLimit != 8 {
			t.Errorf("identity drift on %s: %+v %v", fault, pf, err)
		}
	}
	for _, fault = range []string{"workload-wrong", "workload-correct", "outside-conflict"} {
		pf, err := exec.Preflight(t.Context(), plan)
		if err != nil || pf.Allowed != (fault == "workload-correct") {
			t.Errorf("%s: %+v %v", fault, pf, err)
		}
	}
	resource = "nvidia.com/mig-1g.10gb"
	reject(approve(), "missing-layout", "wrong-profile", "repartition")
}
