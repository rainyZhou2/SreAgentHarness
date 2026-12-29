package sre

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/tools"
)

func TestReadOnlyAdvisoriesValidateScopeClockAndProvenance(t *testing.T) {
	ctx := tools.WithCallInfo(t.Context(), tools.CallInfo{TenantID: "a"})
	digest := "sha256:" + strings.Repeat("a", 64)
	const job = "trainingjob://ml/fit"
	const service = "service://ml/chat"
	now := time.Now().UTC().Truncate(time.Second)
	var fault string
	requests := 0
	client := &http.Client{Transport: kubeRoundTrip(func(r *http.Request) (*http.Response, error) {
		requests++
		if r.Method != http.MethodGet || r.Header.Get("Authorization") != "Bearer unit" {
			t.Errorf("non-readonly request %s", r.Method)
		}
		clock := now
		if fault == "clock" {
			clock = clock.Add(-time.Minute)
		}
		response := func(data any) (*http.Response, error) {
			raw, err := json.Marshal(data)
			if err != nil {
				return nil, err
			}
			out, _ := kubeResponse(200, string(raw))
			out.Header = http.Header{"Date": {clock.Format(http.TimeFormat)}}
			return out, nil
		}
		if fault == "redirect" {
			out, _ := kubeResponse(302, "")
			out.Header = http.Header{"Location": {"https://other.test/"}}
			return out, nil
		}
		switch r.URL.Path {
		case "/v1/decisions/diag-1":
			limit := map[string]any{"pool": "gpu", "ingress": "main", "trafficClass": "short", "incrementRps": 15, "bottleneck": "KV"}
			if fault == "missing" {
				delete(limit, "incrementRps")
			}
			if fault == "wrong-pool" {
				limit["pool"] = "other"
			}
			decision := map[string]any{"requestId": "diag-1", "scope": "east", "policy": digest, "snapshot": digest, "calibration": digest, "proof": digest, "mode": "Shadow", "verdict": "CANDIDATE", "validUntil": now.Add(time.Minute), "steps": []any{map[string]any{"offsetSec": 0, "holdSec": 10, "limits": []any{limit}}}}
			switch fault {
			case "guarded":
				decision["mode"] = "Guarded"
			case "expired":
				decision["validUntil"] = now.Add(-time.Second)
			case "policy":
				decision["policy"] = "unknown"
			case "unknown":
				decision["verdict"] = "UNKNOWN"
				decision["steps"] = []any{}
			}
			return response(decision)
		case "/api/v1/overview", "/api/v1/trends":
			q := r.URL.Query()
			if q.Get("cluster") != "east" || q.Get("policyHash") != digest {
				t.Error("unscoped query", q)
			}
			meta := map[string]any{"access": "viewer", "clusterId": "east", "snapshotHash": digest, "policyHash": digest, "serverTime": clock, "configVersion": "rev1", "observedAt": now, "validUntil": now.Add(time.Minute), "current": true, "complete": true, "lastCaptureComplete": true, "stale": false}
			if r.URL.Path == "/api/v1/overview" {
				return response(map[string]any{"meta": meta})
			}
			if q.Get("workload") != "fit" || q.Get("hash") != digest || q.Get("limit") != "1" {
				t.Error("unbound lookup", q)
			}
			workload := map[string]any{"id": "fit", "kind": "Checkpoint", "mapping": "Trusted", "windowStart": now.Add(-time.Minute), "windowEnd": now, "tableVersion": "v2", "chainTableId": "table", "observedP99Ms": 137, "coOccurrence": "Observed", "causality": "Unknown"}
			switch fault {
			case "wrong-job":
				workload["id"] = "other"
			case "stale":
				meta["stale"] = true
			case "authority":
				meta["access"] = "operator"
			case "hash":
				meta["snapshotHash"] = "wrong"
			case "mapping":
				workload["mapping"] = "MappingUnknown"
			case "version":
				meta["configVersion"] = "other"
			case "missing":
				delete(workload, "observedP99Ms")
			}
			frame := map[string]any{"snapshotHash": digest, "observedAt": now, "configVersion": "rev1", "complete": true, "workloadTotal": 1, "workloads": []any{workload}}
			return response(map[string]any{"meta": meta, "data": map[string]any{"clusterId": "east", "policyHash": digest, "recomputed": true, "frames": []any{frame}}})
		default:
			return nil, fmt.Errorf("unexpected endpoint %s", r.URL.Path)
		}
	})}
	httpCfg := capability.HTTPConfig{URL: "https://read.test", HTTP: client, Token: "unit"}
	cfg := Config{Tenant: "a", Kubernetes: &KubernetesConfig{HTTPConfig: httpCfg, Namespaces: []string{"ml"}}, AIInfra: &AIInfraConfig{Prometheus: httpCfg,
		Inference: []InferenceService{{Ref: service, Engine: "vllm", Selector: `app="ml"`, TTFTSLO: 1}},
		Training:  &TrainingConfig{Jobs: []TrainingJobSLO{{Ref: job, Selector: `app="ml"`, MinStepRate: 1}}}},
		InferShift: &InferShiftConfig{HTTPConfig: httpCfg, Services: map[string]ForecastBinding{service: {Scope: "east", Pool: "gpu", Ingress: "main", TrafficClass: "short", PolicyHash: digest, CalibrationHash: digest}}},
		ThreeFS:    &ThreeFSConfig{HTTPConfig: httpCfg, Cluster: "east", PolicyHash: digest, ConfigVersion: "rev1", Jobs: map[string]string{job: "fit"}}}
	set, err := Build(cfg, capability.Options{})
	if err != nil {
		t.Fatal(err)
	}
	both := []string{"clock", "missing", "redirect"}
	for _, tc := range []struct {
		name, args, want string
		bad              []string
	}{
		{"training.checkpoint_storage", `{"job":"trainingjob://ml/fit"}`, `"observed_p99_ms":137`, []string{"stale", "authority", "hash", "mapping", "version", "wrong-job"}},
		{"inference.capacity_forecast", `{"service":"service://ml/chat","request_id":"diag-1"}`, `"increment_rps":15`, []string{"guarded", "expired", "policy", "wrong-pool"}},
	} {
		var tool tools.Tool
		for _, x := range set.Tools() {
			if x.Descriptor().Name == tc.name {
				tool = x
			}
		}
		if tool == nil || tool.Descriptor().Risk != domain.RiskR0 || tool.Descriptor().Trust != "T3" {
			t.Fatal("missing read-only tool", tc.name)
		}
		fault = ""
		raw, err := tool.Invoke(ctx, "", json.RawMessage(tc.args))
		if err != nil || !strings.Contains(string(raw), tc.want) || !strings.Contains(string(raw), `"advisory_only":true`) {
			t.Fatalf("%s %s %v", tc.name, raw, err)
		}
		count := requests
		if _, err := tool.Invoke(tools.WithCallInfo(ctx, tools.CallInfo{TenantID: "other"}), "", json.RawMessage(tc.args)); err == nil || requests != count {
			t.Fatal("cross-tenant advisory request")
		}
		for _, fault = range append(tc.bad, both...) {
			count = requests
			if _, err := tool.Invoke(ctx, "", json.RawMessage(tc.args)); err == nil {
				t.Errorf("accepted %s %s", tc.name, fault)
			}
			if fault == "redirect" && requests != count+1 {
				t.Errorf("followed redirect on %s", tc.name)
			}
		}
		if tc.name == "inference.capacity_forecast" {
			fault = "unknown"
			raw, err = tool.Invoke(ctx, "", json.RawMessage(tc.args))
			if err != nil || !strings.Contains(string(raw), `"verdict":"UNKNOWN"`) || strings.Contains(string(raw), "increment_rps") {
				t.Fatalf("unknown result %s %v", raw, err)
			}
		}
	}
}
