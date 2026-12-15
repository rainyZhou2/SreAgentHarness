package sre

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/impact"
)

func TestConfigCenterReadOnlyRevisionsAndConfigMapDigestStream(t *testing.T) {
	baseTime := time.Date(2026, 12, 15, 11, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	cmTimeout := "150ms"

	transport := kubeRoundTrip(func(r *http.Request) (*http.Response, error) {
		mu.Lock()
		curTimeout := cmTimeout
		mu.Unlock()

		switch r.URL.Path {
		case "/api/v1/config-releases":
			body, _ := json.Marshal([]map[string]any{
				{
					"id":               "rel-101",
					"namespace":        "prod",
					"name":             "search-runtime",
					"version":          "v2026.12.15-1",
					"previous_version": "v2026.12.14-9",
					"target_subjects":  []string{"deployment://prod/search"},
					"actor":            "release-bot",
					"effective_at":     baseTime.Add(-10 * time.Minute).Format(time.RFC3339),
					"summary":          "enable hybrid reranker",
				},
				{
					"id":              "rel-102-future",
					"namespace":       "prod",
					"name":            "search-runtime",
					"version":         "v2026.12.15-2",
					"target_subjects": []string{"deployment://prod/search"},
					"effective_at":    baseTime.Add(25 * time.Minute).Format(time.RFC3339),
					"summary":         "future config release",
				},
			})
			return kubeResponse(http.StatusOK, string(body))
		case "/api/v1/namespaces/prod/configmaps":
			body, _ := json.Marshal(map[string]any{
				"items": []map[string]any{
					{
						"metadata": map[string]any{
							"name":            "search-cm",
							"namespace":       "prod",
							"resourceVersion": "881",
							"labels":          map[string]string{"app": "search"},
						},
						"data": map[string]string{
							"rerank_timeout": curTimeout,
							"raw_secret_key": "DO_NOT_EXPOSE_RAW_VALUE",
						},
					},
				},
			})
			return kubeResponse(http.StatusOK, string(body))
		default:
			return kubeResponse(http.StatusNotFound, `{"message":"not found"}`)
		}
	})

	httpClient := &http.Client{Transport: transport}
	k, err := newKubernetes(KubernetesConfig{
		HTTPConfig: capability.HTTPConfig{URL: "https://k8s.local", HTTP: httpClient},
		Namespaces: []string{"prod"},
	})
	if err != nil {
		t.Fatal(err)
	}
	cc, err := newConfigCenter(ConfigCenterConfig{
		HTTPConfig:      capability.HTTPConfig{URL: "https://configcenter.local", HTTP: httpClient},
		WatchConfigMaps: true,
	}, k)
	if err != nil {
		t.Fatal(err)
	}

	// Initial collection observes HTTP config releases and baselines ConfigMap digest.
	obs1, err := cc.collect(context.Background(), baseTime)
	if err != nil {
		t.Fatal(err)
	}
	if len(obs1.Relations) < 2 {
		t.Fatalf("expected dependency relations for config release and ConfigMap, got %+v", obs1.Relations)
	}
	for _, f := range obs1.Facts {
		if strings.Contains(f.Value, "DO_NOT_EXPOSE_RAW_VALUE") {
			t.Fatalf("ConfigMap raw payload value must never be stored in world facts: %+v", f)
		}
	}
	if len(obs1.Events) == 0 {
		t.Fatal("expected initial config.released envelopes")
	}
	env0 := obs1.Events[0]
	env0.TenantID = "t1"
	chg, ok := impact.FromEvent(env0)
	if !ok || chg.Category != impact.CategoryConfig {
		t.Fatalf("expected configcenter envelope to normalize into impact.CategoryConfig, got ok=%v change=%+v", ok, chg)
	}

	// Mutate ConfigMap content and verify digest-change event is emitted on next collect.
	mu.Lock()
	cmTimeout = "450ms"
	mu.Unlock()
	obs2, err := cc.collect(context.Background(), baseTime.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	foundCMChange := false
	for _, ev := range obs2.Events {
		if ev.Type == "config.updated" && ev.SubjectRef == "deployment://prod/search" {
			foundCMChange = true
		}
	}
	if !foundCMChange {
		t.Fatalf("expected config.updated event for deployment://prod/search when ConfigMap digest changed, got %+v", obs2.Events)
	}

	// Verify read-only tool enforces historical as_of cutoff.
	toolArgs, _ := json.Marshal(map[string]any{
		"subject": "deployment://prod/search",
		"as_of":   baseTime.Format(time.RFC3339),
	})
	rawOut, err := cc.queryRevisionsTool(context.Background(), "r1", toolArgs)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(rawOut), "DO_NOT_EXPOSE_RAW_VALUE") {
		t.Fatalf("tool output leaked raw ConfigMap payload: %s", string(rawOut))
	}
	var toolResp struct {
		Releases   []configRelease     `json:"releases"`
		ConfigMaps []configMapSnapshot `json:"config_maps"`
	}
	if err := json.Unmarshal(rawOut, &toolResp); err != nil {
		t.Fatal(err)
	}
	if len(toolResp.Releases) != 1 || toolResp.Releases[0].ID != "rel-101" {
		t.Fatalf("expected historical as_of cutoff to exclude future rel-102-future, got %+v", toolResp.Releases)
	}
	if len(toolResp.ConfigMaps) != 1 || toolResp.ConfigMaps[0].ConfigMapRef != "configmap://prod/search-cm" {
		t.Fatalf("expected bound ConfigMap snapshot, got %+v", toolResp.ConfigMaps)
	}

	// Verify webhook normalization via Build(Config{...}).
	set, err := Build(Config{
		Tenant: "t1",
		Kubernetes: &KubernetesConfig{
			HTTPConfig: capability.HTTPConfig{URL: "https://k8s.local", HTTP: httpClient},
			Namespaces: []string{"prod"},
		},
		ConfigCenter: &ConfigCenterConfig{
			HTTPConfig:      capability.HTTPConfig{URL: "https://configcenter.local", HTTP: httpClient},
			WatchConfigMaps: true,
		},
	}, capability.Options{})
	if err != nil {
		t.Fatal(err)
	}
	norm, ok := set.Normalizer("configcenter")
	if !ok || norm == nil {
		t.Fatal("expected configcenter webhook source registered in capability.Set")
	}
	envs, err := norm(context.Background(), "t1", http.Header{}, []byte(`{"id":"rel-200","namespace":"prod","name":"search-flags","version":"v9","target_subjects":["deployment://prod/search"]}`), baseTime)
	if err != nil || len(envs) != 1 || envs[0].Type != "config.released" {
		t.Fatalf("unexpected webhook normalization: err=%v envs=%+v", err, envs)
	}
}
