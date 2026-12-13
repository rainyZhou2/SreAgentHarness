package sre

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/quota"
)

func TestFailoverChecksBeforeWrite(t *testing.T) {
	var mu sync.Mutex
	var vs map[string]any
	if err := json.Unmarshal([]byte(`{"metadata":{"uid":"vs1","generation":4,"resourceVersion":"8"},"spec":{"http":[{"name":"llm","route":[{"destination":{"host":"local"},"weight":100},{"destination":{"host":"west"},"weight":0}]}]}}`), &vs); err != nil {
		t.Fatal(err)
	}
	puts := 0
	stamp := time.Now().Unix() - 5
	headroom := "100"
	healthy := "1"
	srv := serve(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.URL.Path == vsPath("prod", "chat") {
			if r.Method == http.MethodPut {
				puts++
				if err := json.NewDecoder(r.Body).Decode(&vs); err != nil {
					t.Error(err)
				}
			}
			writeJSON(w, vs)
			return
		}
		q := r.URL.Query().Get("query")
		value := headroom
		switch {
		case strings.HasPrefix(q, "timestamp("):
			value = fmt.Sprint(stamp)
		case strings.HasPrefix(q, "harness_failover_ready"):
			value = healthy
		case strings.HasPrefix(q, "harness_route_requests_per_second"):
			value = "80"
		}
		writeJSON(w, map[string]any{"status": "success", "data": map[string]any{"result": []any{vec(value, nil)}}})
	})
	h := capability.HTTPConfig{URL: srv.URL}
	off := false
	const ref = "virtualservice://prod/chat"
	route := FailoverRoute{Service: "service://prod/chat", Route: "llm", From: "local", To: "west", Cluster: "west-1", RemoteService: "chat", PeakRPS: 200, Step: 20}
	caps, err := Capabilities(Config{Kubernetes: &KubernetesConfig{HTTPConfig: h, Namespaces: []string{"prod"}, DryRun: &off}, Traffic: &TrafficConfig{Failover: map[string]FailoverRoute{ref: route}}, AIInfra: &AIInfraConfig{Prometheus: h, Inference: []InferenceService{{Ref: route.Service, Engine: "vllm", Selector: `namespace="prod"`, TTFTSLO: 1}}}})
	if err != nil {
		t.Fatal(err)
	}
	var a *trafficShift
	for _, c := range caps {
		if tr, ok := c.(*traffic); ok {
			a = &trafficShift{tr}
		}
	}
	p := plan("traffic.shift", ref, shiftArgs{Route: "llm", Weights: map[string]int{"local": 80, "west": 20}})
	p.TargetUID, p.TargetVersion = "vs1", "4"
	pf, err := a.Preflight(ctx, p)
	if err != nil || !pf.Allowed || len(pf.Resources) != 1 || pf.Resources[0].Units != 40 {
		t.Fatalf("preflight %+v %v", pf, err)
	}
	if _, err = a.Execute(ctx, p, p.EffectKey); err == nil {
		t.Fatal("unreserved shift")
	}
	p.Resources, err = quota.Demands(pf.Resources)
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"capacity", "stale", "unhealthy"} {
		mu.Lock()
		headroom, healthy, stamp = "100", "1", time.Now().Unix()-5
		switch bad {
		case "capacity":
			headroom = "39"
		case "stale":
			stamp -= 600
		case "unhealthy":
			healthy = "0"
		}
		mu.Unlock()
		if _, err = a.Execute(ctx, p, p.EffectKey); err == nil {
			t.Fatal(bad)
		}
	}
	mu.Lock()
	healthy = "1"
	mu.Unlock()
	if _, err = a.Execute(ctx, p, p.EffectKey); err != nil {
		t.Fatal(err)
	}
	result, err := a.Inspect(ctx, p)
	if err != nil || result.Ready == nil || *result.Ready {
		t.Fatalf("accepted pre-shift observations %+v %v", result, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if puts != 1 {
		t.Fatal(puts)
	}
}
