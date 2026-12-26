package sre

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/tools"
)

func TestKubernetesLogSummary(t *testing.T) {
	var calls atomic.Int32
	srv := serve(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		switch r.URL.Path {
		case "/api/v1/namespaces/prod/pods":
			if r.URL.Query().Get("labelSelector") != "app=cart" {
				t.Error("selector")
			}
			fmt.Fprint(w, `{"items":[{"metadata":{"name":"cart-1","namespace":"prod","labels":{"app":"cart"}}}]}`)
		case "/api/v1/namespaces/prod/pods/cart-1/log":
			if r.URL.Query().Get("limitBytes") == "" || r.URL.Query().Get("sinceSeconds") == "" {
				t.Error("unbounded")
			}
			fmt.Fprintln(w, "status=503 secret=forbidden\nunknown\n{\"status\":200}")
		default:
			t.Errorf("unexpected request %v", r.URL)
		}
	})
	for _, enabled := range []bool{false, true} {
		set, err := Build(Config{Tenant: "t", Kubernetes: &KubernetesConfig{HTTPConfig: capability.HTTPConfig{URL: srv.URL}, Namespaces: []string{"prod"}, LogSummary: enabled}}, capability.Options{})
		if err != nil {
			t.Fatal(err)
		}
		tool, ok := tools.NewRegistry(set.Tools()...).Lookup("k8s.log_summary")
		if ok != enabled {
			t.Fatal("opt-in")
		}
		if !ok {
			continue
		}
		for _, args := range []string{`{"namespace":"other","app":"cart"}`, `{"namespace":"prod","app":"x,y"}`} {
			if _, err := tool.Invoke(t.Context(), "", json.RawMessage(args)); err == nil {
				t.Fatal("accepted", args)
			}
		}
		got, err := tool.Invoke(t.Context(), "", json.RawMessage(`{"namespace":"prod","app":"cart"}`))
		if err != nil || calls.Load() != 2 || strings.Contains(string(got), "forbidden") || !strings.Contains(string(got), `"503":1`) || !strings.Contains(string(got), `"200":1`) {
			t.Fatalf("%s %d %v", got, calls.Load(), err)
		}
	}
}
