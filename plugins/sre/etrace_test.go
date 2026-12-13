package sre

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"go-sre-harness/internal/capability"
)

func TestTraceProofReadsPinnedPages(t *testing.T) {
	const trace = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	for _, mode := range []string{"complete", "other-tenant", "stale-page", "partial"} {
		t.Run(mode, func(t *testing.T) {
			srv := serve(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "GET" {
					t.Error(r.Method)
				}
				q := r.URL.Query()
				switch r.URL.Path {
				case "/api/v1/traces/" + trace + "/offcpu":
					if q.Get("namespace") != "prod" {
						t.Error(q)
					}
					fmt.Fprintf(w, `{"trace_id":"%s","spans":[{"service":"llm","span_id":"abc","start":"2026-01-01T00:00:00Z","end":"2026-01-01T00:00:02Z","attributes":{"etrace.source_instance":"a","etrace.sequence":"2","request.id":"r1","batch.id":"b1","inference.phase":"decode","secret":"ignored"}},{"service":"other","span_id":"z"}]}`, trace)
				case "/api/v1/diagnoses/job1":
					tenant := "t"
					if mode == "other-tenant" {
						tenant = "other"
					}
					fmt.Fprintf(w, `{"graph_revision":"7","tenant":"%s","job_id":"deployment-a","status":"COMPLETE","clock_quality":"calibrated","target":{"source_instance":"a","sequence":"2"},"coverage":{"accepted_events":2,"sources_with_gaps":%d}}`, tenant, map[bool]int{true: 1}[mode == "partial"])
				case "/api/v1/diagnoses/job1/graph":
					if q.Get("revision") != "7" {
						t.Error(q)
					}
					if q.Get("type") == "edges" {
						fmt.Fprint(w, `{"graph_revision":"7","status":"COMPLETE","edges":[{"prerequisite":{"source_instance":"a","sequence":"1"},"dependent":{"source_instance":"a","sequence":"2"},"grade":"SEMANTIC","relation":"CUDA_STREAM_ORDER","rule":"stream","evidence_refs":[{"source_instance":"a","sequence":"1"}]}]}`)
						return
					}
					seq, next, rev := 1, "1", 7
					if q.Get("offset") == "1" {
						seq, next = 2, "null"
						if mode == "stale-page" {
							rev++
						}
					}
					fmt.Fprintf(w, `{"status":"COMPLETE","graph_revision":"%d","next_offset":%s,"nodes":[{"host":"node","kind":"activity","provider":"cuda","event":{"source_instance":"a","sequence":"%d"},"begin":{"normalized_ns":"1767225600000000%d00","uncertainty_ns":"1"}}]}`, rev, next, seq, seq)
				default:
					t.Errorf("unexpected %s", r.URL)
				}
			})
			cfg := capability.HTTPConfig{URL: srv.URL}
			set, err := Build(Config{Tenant: "t", ETrace: &ETraceConfig{HTTPConfig: cfg, Services: map[string]TraceBinding{"service://prod/chat": {Service: "llm", Job: "deployment-a", Namespace: "prod"}}}, AIInfra: &AIInfraConfig{Prometheus: cfg, Inference: []InferenceService{{Engine: "sglang", Selector: `namespace="prod"`, Ref: "service://prod/chat", TTFTSLO: 1}}}}, capability.Options{})
			if err != nil {
				t.Fatal(err)
			}
			for _, tool := range set.Tools() {
				if tool.Descriptor().Name != "inference.trace" {
					continue
				}
				args := json.RawMessage(`{"service":"service://prod/chat","trace_id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","diagnosis_id":"job1","from":"2026-01-01T00:00:00Z","to":"2026-01-01T00:00:02Z"}`)
				data, err := tool.Invoke(ctx, "", args)
				if mode == "stale-page" || mode == "other-tenant" {
					if err == nil {
						t.Fatal(string(data))
					}
					return
				}
				if err != nil || strings.Contains(string(data), "secret") || !strings.Contains(string(data), "b1") || strings.Contains(string(data), "semantic_dependency") != (mode == "complete") {
					t.Fatalf("%s %v", data, err)
				}
				return
			}
			t.Fatal("trace tool missing")
		})
	}
}
