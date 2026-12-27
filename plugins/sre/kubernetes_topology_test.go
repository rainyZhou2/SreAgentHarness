package sre

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/plugin"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/world"
)

const (
	topoNodes         = "/api/v1/nodes"
	topoDeployments   = "/apis/apps/v1/namespaces/prod/deployments"
	topoRS            = "/apis/apps/v1/namespaces/prod/replicasets"
	topoPods          = "/api/v1/namespaces/prod/pods"
	topoServices      = "/api/v1/namespaces/prod/services"
	topoSlices        = "/apis/discovery.k8s.io/v1/namespaces/prod/endpointslices"
	topoServiceRef    = "service://prod/public"
	topoPodRef        = "pod://prod/cart-abc"
	topoDeploymentRef = "deployment://prod/cart"
)

func topologyAPI() map[string]string {
	return map[string]string{
		topoNodes:       `{"items":[{"metadata":{"name":"worker","uid":"n"}}]}`,
		topoDeployments: `{"items":[{"metadata":{"namespace":"prod","name":"cart","uid":"d"},"spec":{"template":{"metadata":{"labels":{"app":"not-a-service"}}}}}]}`,
		topoRS:          `{"items":[{"metadata":{"namespace":"prod","name":"cart-a","uid":"r","ownerReferences":[{"kind":"Deployment","name":"cart","uid":"d","controller":true}]}}]}`,
		topoPods:        `{"items":[{"metadata":{"namespace":"prod","name":"cart-abc","uid":"p","ownerReferences":[{"kind":"ReplicaSet","name":"cart-a","uid":"r","controller":true}]},"spec":{"nodeName":"worker"}}]}`,
		topoServices:    `{"items":[{"metadata":{"namespace":"prod","name":"public","uid":"s"},"spec":{"type":"ClusterIP"}}]}`,
		topoSlices: `{"items":[{"metadata":{"namespace":"prod","name":"public-a","uid":"a","labels":{"kubernetes.io/service-name":"public"},"ownerReferences":[{"kind":"Service","name":"public","uid":"s","controller":true}]},"endpoints":[
			{"targetRef":{"kind":"Pod","name":"cart-abc","namespace":"prod","uid":"p"},"conditions":{"ready":true}},
			{"targetRef":{"kind":"Pod","name":"cart-abc","namespace":"prod","uid":"p"},"conditions":{"ready":true}}
		]}]}`,
	}
}

func topologyConfig(t *testing.T, data map[string]string) Config {
	t.Helper()
	var cfg Config
	if err := json.Unmarshal([]byte(`{"tenant":"org","kubernetes":{"url":"https://cluster.test","namespaces":["prod"],"discover_services":true}}`), &cfg); err != nil {
		t.Fatal(err)
	}
	cfg.Kubernetes.HTTP = &http.Client{Transport: kubeRoundTrip(func(r *http.Request) (*http.Response, error) {
		if r.Method != http.MethodGet || r.URL.Query().Get("limit") == "" {
			t.Fatalf("unbounded or mutating request %s %s", r.Method, r.URL)
		}
		key := r.URL.Path
		if cursor := r.URL.Query().Get("continue"); cursor != "" {
			key += "?" + cursor
		}
		body, ok := data[key]
		if !ok {
			t.Fatalf("unexpected request %s", r.URL)
		}
		if body == "denied" {
			return kubeResponse(403, "do-not-log-this")
		}
		return kubeResponse(200, body)
	})}
	return cfg
}

func TestKubernetesServiceTopologySnapshot(t *testing.T) {
	data := topologyAPI()
	data[topoSlices+"?page/2"] = data[topoSlices]
	data[topoSlices] = `{"metadata":{"continue":"page/2"},"items":[]}`
	now := time.Now().UTC().Truncate(time.Second)
	set, err := Build(topologyConfig(t, data), capability.Options{Clock: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	store, err := cpsql.OpenSQLite(filepath.Join(t.TempDir(), "world.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	store.Clock = func() time.Time { return now }
	ws := world.Service{Store: store, Clock: store.Clock}
	env := plugin.WorkEnv{
		AssertFact:   func(ctx context.Context, f world.Fact) error { _, _, err := store.AssertFact(ctx, f); return err },
		UpsertEntity: func(ctx context.Context, e world.Entity) error { _, err := store.UpsertEntity(ctx, e, now); return err },
		AssertRelation: func(ctx context.Context, r world.Relation) error {
			_, _, err := store.AssertRelation(ctx, r)
			return err
		},
		RetractRelation: func(ctx context.Context, tenant, from, typ, to, source string, at time.Time) error {
			return store.RetractRelation(ctx, tenant, from, typ, to, source, at, at)
		},
	}
	collect := func() error { return set.CollectOnce(t.Context(), env, "kubernetes", "topology") }
	snapshot := func(tenant string) world.Snapshot {
		t.Helper()
		s, err := ws.Snapshot(t.Context(), world.SnapshotRequest{TenantID: tenant, Subjects: []string{topoServiceRef}, Depth: 2})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	if err := collect(); err != nil {
		t.Fatal(err)
	}
	for ref, uid := range map[string]string{topoServiceRef: "s", topoPodRef: "p", topoDeploymentRef: "d", "node://worker": "n"} {
		entity, err := store.GetEntity(t.Context(), "org", ref)
		if err != nil || entity.Attributes[action.AttrUID] != uid {
			t.Fatalf("entity %s = %+v, err %v", ref, entity, err)
		}
	}
	if s := snapshot("other"); len(s.Relations)+len(s.Facts) != 0 {
		t.Fatalf("leaked snapshot %+v", s)
	}
	full := snapshot("org")
	rec := recorder{relations: full.Relations}
	if len(full.Relations) != 4 || !rec.hasRelation(topoServiceRef, "backed_by", topoPodRef) || !rec.hasRelation(topoServiceRef, "deployed_as", topoDeploymentRef) || !rec.hasRelation(topoDeploymentRef, "owns", topoPodRef) || !rec.hasRelation(topoPodRef, "runs_on", "node://worker") {
		t.Fatalf("incomplete graph %+v", full.Relations)
	}
	f, ok, conflict := full.Value(topoServiceRef, "ready_backends")
	if !ok || conflict || f.Value != "1" || f.Source != "kubernetes" || f.ExpiresAt == nil || !f.ExpiresAt.Equal(now.Add(90*time.Second)) {
		t.Fatalf("ready backend fact %+v", f)
	}
	now = now.Add(30 * time.Second)
	if err := collect(); err != nil {
		t.Fatal(err)
	}
	now = now.Add(61 * time.Second)
	data[topoSlices+"?page/2"] = "denied"
	if err := collect(); err == nil || !strings.Contains(err.Error(), "403") || strings.Contains(err.Error(), "do-not-log-this") {
		t.Fatalf("list failure %v", err)
	}
	if s := snapshot("org"); len(s.Relations) != 4 || s.IsStale(f.ID) {
		t.Fatalf("lost last complete observation %+v", s)
	}
	now = now.Add(29 * time.Second)
	if s := snapshot("org"); len(s.Relations) != 0 || !s.IsStale(f.ID) {
		t.Fatalf("expired observation %+v", s)
	}
	data[topoSlices+"?page/2"] = topologyAPI()[topoSlices]
	if err := collect(); err != nil {
		t.Fatal(err)
	}
	now = now.Add(30 * time.Second)
	data[topoSlices] = `{"items":[]}`
	if err := collect(); err != nil {
		t.Fatal(err)
	}
	s := snapshot("org")
	if f, ok, _ := s.Value(topoServiceRef, "ready_backends"); !ok || f.Value != "0" || len(s.Relations) != 0 {
		t.Fatalf("missing successful withdrawal %+v", s)
	}
}

func TestKubernetesServiceTopologyIdentity(t *testing.T) {
	for _, tt := range []struct {
		name, path, before, after string
		backend, owns             bool
	}{
		{"reused service", topoSlices, `"uid":"s"`, `"uid":"old"`, false, true},
		{"cross namespace", topoSlices, `"namespace":"prod","uid":"p"`, `"namespace":"other","uid":"p"`, false, true},
		{"reused pod", topoSlices, `"uid":"p"`, `"uid":"old"`, false, true},
		{"unready pod", topoSlices, `"ready":true`, `"ready":false`, false, true},
		{"unknown readiness", topoSlices, `"ready":true`, `"ready":null`, false, true},
		{"terminating endpoint", topoSlices, `"ready":true`, `"ready":true,"terminating":true`, false, true},
		{"reused replica set", topoPods, `"uid":"r"`, `"uid":"old"`, true, false},
		{"reused deployment", topoRS, `"uid":"d"`, `"uid":"old"`, true, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			data := topologyAPI()
			data[tt.path] = strings.ReplaceAll(data[tt.path], tt.before, tt.after)
			set, err := Build(topologyConfig(t, data), capability.Options{})
			if err != nil {
				t.Fatal(err)
			}
			rec := &recorder{}
			if err := set.CollectOnce(t.Context(), rec.env(), "kubernetes", "topology"); err != nil {
				t.Fatal(err)
			}
			if rec.hasRelation(topoServiceRef, "backed_by", topoPodRef) != tt.backend || rec.hasRelation(topoDeploymentRef, "owns", topoPodRef) != tt.owns || rec.hasRelation(topoServiceRef, "deployed_as", topoDeploymentRef) != (tt.backend && tt.owns) || rec.hasRelation("service://prod/not-a-service", "deployed_as", topoDeploymentRef) {
				t.Fatalf("wrong identity %+v", rec.relations)
			}
		})
	}
}

func TestKubernetesServiceTopologyPartialList(t *testing.T) {
	for _, tt := range []struct{ name, path, body string }{
		{"missing items", topoServices, `{}`},
		{"null items", topoSlices, `{"items":null}`},
		{"wrong namespace", topoPods, strings.Replace(topologyAPI()[topoPods], "prod", "other", 1)},
		{"oversized pod list", topoPods, `{"metadata":{"continue":"omitted"},"items":[{"metadata":{"namespace":"prod","name":"p","uid":"p"}}]}`},
		{"cycle", topoSlices, `{"metadata":{"continue":"loop"},"items":[]}`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			data := topologyAPI()
			data[tt.path] = tt.body
			data[topoSlices+"?loop"] = tt.body
			cfg := topologyConfig(t, data)
			cfg.Kubernetes.MaxPods = 1
			set, err := Build(cfg, capability.Options{})
			if err != nil {
				t.Fatal(err)
			}
			rec := &recorder{}
			if err := set.CollectOnce(t.Context(), rec.env(), "kubernetes", "topology"); err == nil || len(rec.relations)+len(rec.facts) > 0 {
				t.Fatalf("partial list applied, err %v", err)
			}
		})
	}
}

func TestKubernetesServiceTopologyOptInAndCancellation(t *testing.T) {
	data := topologyAPI()
	delete(data, topoServices)
	delete(data, topoSlices)
	cfg := topologyConfig(t, data)
	legacy := KubernetesConfig{HTTPConfig: cfg.Kubernetes.HTTPConfig, Namespaces: []string{"prod"}}
	k, err := newKubernetes(legacy)
	if err != nil {
		t.Fatal(err)
	}
	o, err := k.collect(t.Context(), time.Now())
	if err != nil || len(o.Relations) != 3 {
		t.Fatalf("legacy topology %+v, %v", o.Relations, err)
	}
	cfg.Kubernetes.HTTP.Transport = kubeRoundTrip(func(r *http.Request) (*http.Response, error) { return nil, r.Context().Err() })
	set, err := Build(cfg, capability.Options{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := set.CollectOnce(ctx, (&recorder{}).env(), "kubernetes", "topology"); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation %v", err)
	}
}

func TestKubernetesServiceTopologyRefusesWrongTenantBeforeRead(t *testing.T) {
	cfg := topologyConfig(t, nil)
	set, err := Build(cfg, capability.Options{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := capability.WithDelegation(t.Context(), capability.Delegation{TenantID: "other", Subject: "viewer", ReadOnly: true})
	if err := set.CollectOnce(ctx, (&recorder{}).env(), "kubernetes", "topology"); !errors.Is(err, capability.ErrInvalid) {
		t.Fatalf("unbound tenant error %v", err)
	}
}

func TestKubernetesServiceTopologyCoverage(t *testing.T) {
	for _, tt := range []struct{ name, path, before, after, coverage string }{
		{"invalid owner", topoSlices, `"controller":true`, `"controller":false`, "partial"},
		{"published unready", topoServices, `"type":"ClusterIP"`, `"publishNotReadyAddresses":true`, "partial"},
		{"external service", topoServices, `"ClusterIP"`, `"ExternalName"`, "external"},
		{"external target", topoSlices, `"kind":"Pod"`, `"kind":"Node"`, "partial"},
		{"no serving", topoSlices, `"ready":true`, `"ready":true,"serving":false`, "complete"},
		{"conflicting readiness", topoSlices, `"ready":true`, `"ready":false`, "partial"},
		{"terminating pod", topoPods, `"name":"cart-abc"`, `"deletionTimestamp":"2026-11-08T10:00:00Z","name":"cart-abc"`, "partial"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			data := topologyAPI()
			n := -1
			if tt.name == "conflicting readiness" {
				n = 1
			}
			data[tt.path] = strings.Replace(data[tt.path], tt.before, tt.after, n)
			set, err := Build(topologyConfig(t, data), capability.Options{})
			if err != nil {
				t.Fatal(err)
			}
			rec := &recorder{}
			if err := set.CollectOnce(t.Context(), rec.env(), "kubernetes", "topology"); err != nil {
				t.Fatal(err)
			}
			f, ok := rec.fact(topoServiceRef, "endpoint_coverage")
			if !ok || f.Value != tt.coverage || rec.hasRelation(topoServiceRef, "backed_by", topoPodRef) || rec.hasRelation(topoServiceRef, "deployed_as", topoDeploymentRef) {
				t.Fatalf("unsafe or incomplete endpoint coverage %+v %+v", f, rec.relations)
			}
		})
	}
}
