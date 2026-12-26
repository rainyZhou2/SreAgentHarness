package sre

import (
	"fmt"
	"net/http"
	"testing"
	"time"

	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/outcome"
)

func TestServiceRecoveryRequiresFinalPrometheusStep(t *testing.T) {
	for _, tc := range []struct {
		name, tail string
		valid      bool
	}{
		{"healthy", `,[1060,"1"]`, true}, {"gap", "", false}, {"off_grid", `,[1059,"1"]`, false}, {"nan", `,[1060,"NaN"]`, false}, {"infinite", `,[1060,"+Inf"]`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := serve(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Get("query") != `up{service="cart"}` || r.URL.Query().Get("step") != "15" {
					t.Errorf("unexpected request %s", r.URL)
				}
				fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[{"values":[[1045,"1"]%s]}]}}`, tc.tail)
			})
			p, err := newPrometheus(PrometheusConfig{HTTPConfig: capability.HTTPConfig{URL: srv.URL}, Queries: map[string]string{"ready": `up{service="${service}"}`}})
			if err != nil {
				t.Fatal(err)
			}
			res, err := p.QueryRange(t.Context(), outcome.MetricQuery{Query: "ready", TargetRef: "service://prod/cart", Start: time.Unix(1000, 0), End: time.Unix(1067, 0)})
			if (err == nil) != tc.valid || res.EvidenceRef == "" || (!tc.valid && len(res.Samples) != 0) {
				t.Fatalf("samples=%v error=%v", res, err)
			}
		})
	}
}

func TestShortRecoveryWindowUsesConfiguredSampling(t *testing.T) {
	srv := serve(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("step") != "2" {
			t.Error("wrong interval")
		}
		fmt.Fprint(w, `{"status":"success","data":{"resultType":"matrix","result":[{"values":[[1002,"1"],[1004,"1"],[1014,"1"]]}]}}`)
	})
	cfg := PrometheusConfig{HTTPConfig: capability.HTTPConfig{URL: srv.URL}, Queries: map[string]string{"ready": "up"}, ScrapeIntervalSeconds: 2}
	p, err := newPrometheus(cfg)
	if err != nil {
		t.Fatal(err)
	}
	res, err := p.QueryRange(t.Context(), outcome.MetricQuery{TargetRef: "service://prod/cart", Query: "ready", Start: time.Unix(1000, 0), End: time.Unix(1015, 0)})
	if err != nil || len(res.Samples) != 3 {
		t.Fatal(res, err)
	}
	cfg.ScrapeIntervalSeconds = -1
	if _, err := newPrometheus(cfg); err == nil {
		t.Fatal("negative interval")
	}
}
