package sre

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go-sre-harness/internal/capability"
	inv "go-sre-harness/internal/inventory"
)

func TestInventorySyncContinuity(t *testing.T) {
	for _, fault := range []string{"", "expired", "disconnect", "rbac", "rebuilt", "gap", "retry", "pagination"} {
		t.Run(fault, func(t *testing.T) {
			var full atomic.Int32
			var rebuilt atomic.Bool
			reader := actionKube(t, true, func(r *http.Request) (*http.Response, error) {
				q := r.URL.Query()
				if r.Method != http.MethodGet {
					t.Fatal("write in read-only collector")
				}
				if r.URL.Path == "/api/v1/namespaces/kube-system" {
					if rebuilt.Load() {
						return kubeResponse(200, `{"metadata":{"uid":"replaced"}}`)
					}
					return kubeResponse(200, gpuFixture(r.URL.Path))
				}
				if q.Get("limit") == "1" {
					return kubeResponse(200, `{"metadata":{"resourceVersion":"barrier"},"items":[]}`)
				}
				if q.Get("watch") == "true" {
					if q.Get("timeoutSeconds") != "10" {
						t.Errorf("barrier watch window too short: %s", q.Get("timeoutSeconds"))
					}
					if q.Get("resourceVersion") != "initial" && q.Get("resourceVersion") != "barrier" {
						t.Errorf("watch cursor %v", q)
					}
					switch fault {
					case "expired":
						return kubeResponse(200, `{"type":"ERROR","object":{"code":410}}`)
					case "disconnect":
						return kubeResponse(200, `{"type":`)
					case "rbac":
						return kubeResponse(403, `{}`)
					case "gap":
						return kubeResponse(200, "")
					case "retry":
						resp, _ := kubeResponse(429, "throttled")
						resp.Header = http.Header{"Retry-After": {"9"}}
						return resp, nil
					}
					body := `{"type":"BOOKMARK","object":{"metadata":{"resourceVersion":"barrier"}}}`
					if r.URL.Path == "/api/v1/pods" {
						body += "\n" + `{"type":"ADDED","object":{"metadata":{"name":"p","namespace":"prod","uid":"pod","resourceVersion":"a"},"spec":{"nodeName":"gpu-node","containers":[{"name":"test","resources":{"limits":{"nvidia.com/gpu":"2"}}}]}}}`
					}
					return kubeResponse(200, body)
				}
				full.Add(1)
				if fault == "pagination" {
					if q.Get("continue") != "" {
						return kubeResponse(200, `{"metadata":{"resourceVersion":"lost"},"items":[]}`)
					}
					return kubeResponse(200, `{"metadata":{"resourceVersion":"initial","continue":"next"},"items":[{"metadata":{"name":"a","uid":"a","resourceVersion":"a"}}]}`)
				}
				data := strings.Replace(gpuFixture(r.URL.Path), `{"items"`, `{"metadata":{"resourceVersion":"initial"},"items"`, 1)
				data = strings.Replace(data, `"name":"gpu-node"`, `"name":"gpu-node","resourceVersion":"old"`, 1)
				return kubeResponse(200, data)
			})
			source := newInventorySource(reader.k.c, "cluster-east")
			if err := source.bootstrap(t.Context()); err != nil {
				if fault == "pagination" {
					return
				}
				t.Fatal(err)
			}
			if fault == "pagination" {
				t.Fatal("accepted inconsistent pagination")
			}
			if fault == "rebuilt" {
				rebuilt.Store(true)
			}
			v, err := source.advance(t.Context())
			if fault != "" {
				if err == nil {
					t.Fatal("accepted ambiguous stream")
				}
				if fault == "retry" && inventoryRetry(err, 1) < 9*time.Second {
					t.Fatal("Retry-After ignored")
				}
				return
			}
			if err != nil || full.Load() != 2 || v.PodsAt.Version != "a" || v.Occupied["gpu-node"].GPUs["nvidia.com/gpu"]["pod"] != 2 {
				t.Fatal(v, err, full.Load())
			}
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			if _, err := source.advance(ctx); !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
		})
	}
}

func TestInventorySourceModeRequiresInjectedStore(t *testing.T) {
	cfg := Config{Tenant: "t", Kubernetes: &KubernetesConfig{HTTPConfig: capability.HTTPConfig{URL: "https://kube.test"}, Namespaces: []string{"prod"}}, AIInfra: &AIInfraConfig{Inventory: &InventoryConfig{Mode: "enforce", ClusterUID: "u"}}}
	if _, err := Capabilities(cfg); !errors.Is(err, inv.ErrIncomplete) {
		t.Fatal("unwired enforce mode", err)
	}
}
