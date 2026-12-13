package sre

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/mitigation"
)

func TestInferencePlansUseTelemetry(t *testing.T) {
	for _, engine := range []string{"sglang", "vllm"} {
		t.Run(engine, func(t *testing.T) {
			fk := fakeKube{gpus: 2, gen: 7, replicas: 3, anno: map[string]string{replicaOwner: "sre-harness"}}
			srv := serve(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet {
					t.Errorf("unexpected write %s", r.Method)
				}
				if r.URL.Path != "/api/v1/query" {
					fk.handler(w, r)
					return
				}
				q := r.URL.Query().Get("query")
				value := "1"
				switch {
				case strings.HasPrefix(q, "min(timestamp(DCGM"):
					value = fmt.Sprint(time.Now().Unix() - 5)
				case strings.HasPrefix(q, "count(DCGM"):
					value = "8"
				case strings.HasPrefix(q, "DCGM"):
					writeJSON(w, map[string]any{"status": "success", "data": map[string]any{"result": []any{}}})
					return
				case strings.Contains(q, "prompt_tokens_total"):
					value = "450"
				case strings.Contains(q, "_count"):
					value = "29"
				case strings.Contains(q, `role="prefill"`):
					value = "20"
				case strings.HasPrefix(q, "histogram_quantile"):
					value = "2"
				}
				writeJSON(w, map[string]any{"status": "success", "data": map[string]any{"result": []any{vec(value, nil)}}})
			})
			h := capability.HTTPConfig{URL: srv.URL}
			svc := InferenceService{Ref: "deployment://prod/llama", Engine: engine, Selector: `namespace="prod"`, TTFTSLO: 1, GPUsPerReplica: 2, Cost: &CostModel{GPUHourUSD: 3}, Prefill: &ServingPool{Ref: "deployment://prod/checkout", Selector: `role="prefill"`, MaxReplicas: 10, MaxStep: 3, RPSPerReplica: 10, TokensPerReplica: 100}}
			caps, err := Capabilities(Config{Kubernetes: &KubernetesConfig{HTTPConfig: h, Namespaces: []string{"prod"}}, AIInfra: &AIInfraConfig{Prometheus: h, Inference: []InferenceService{svc}}})
			if err != nil {
				t.Fatal(err)
			}
			var inf *inference
			for _, c := range caps {
				if i, ok := c.(*inference); ok {
					inf = i
				}
			}
			a, err := inf.assessServing(t.Context(), svc)
			if err != nil || a.Forecasts["prefill"].ExtraGPUs != 4 || a.Engine != engine || a.WithinLatencySLO {
				t.Fatalf("assessment %+v: %v", a, err)
			}
			data, err := inf.toolDiagnose(ctx, "", json.RawMessage(`{"service":"deployment://prod/llama"}`))
			if err != nil {
				t.Fatal(err)
			}
			var res struct{ Plans []mitigation.Option }
			if json.Unmarshal(data, &res) != nil || len(res.Plans) != 2 {
				t.Fatalf("plans %s", data)
			}
			p := res.Plans[0]
			if p.Blocked != "" || p.Replicas != 5 || p.ExtraGPUs != 4 || p.ExtraUSD == nil || *p.ExtraUSD != 12 || p.EstimatedTTFT == nil || *p.EstimatedTTFT >= 2 || res.Plans[1].Blocked == "" {
				t.Fatalf("forecast %s", data)
			}
		})
	}
}
