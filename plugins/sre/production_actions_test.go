package sre

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/governance"
	"go-sre-harness/internal/workengine"
)

func TestProductionActionVersionGates(t *testing.T) {
	dep := workengine.Deployment{Tier: governance.TierProduction, StoreKind: "postgres", AuthMode: "oidc", ArtifactStore: "s3", PolicyVersion: "v1", PolicyCustom: true, AuditSink: true, SecurityEnforced: true}
	sources := []governance.SourceStatus{{ID: "prom", Kind: "metrics", State: "ACTIVE", Healthy: true, Probed: true, Required: true}}
	for _, ex := range []action.Executor{&servingScale{pool: "prefill"}, &servingScale{pool: "decode"}, &nodeCordon{}, &trafficShift{}} {
		d := ex.Descriptor()
		flags := workengine.Flags{Engine: true, Actions: true, RequireKnownTarget: true, RequireDistinctApprover: true, ActionAllowlist: []string{d.Name}, ActionScope: []string{d.ResourceKinds[0] + "://prod/app"}}
		input := workengine.GateInput(dep, flags, workengine.ExpectedSchema(), nil, []action.Descriptor{d}, nil, sources, time.Now())
		if a := governance.Evaluate(input); a.Stage != governance.G4 || d.Risk != "R2" {
			t.Errorf("%s: %s %v", d.Name, a.Stage, a.Reasons)
		}
	}
}

func TestCordonRejectsVersionDrift(t *testing.T) {
	n := 0
	k := actionKube(t, false, func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodPatch {
			n++
		}
		return kubeResponse(200, `{"metadata":{"uid":"same","resourceVersion":"rv8"}}`)
	})
	a := &nodeCordon{k}
	p := action.Plan{TargetRef: "node://gpu", TargetUID: "same", TargetVersion: "rv7"}
	if pf, _ := a.Preflight(ctx, p); pf.Allowed {
		t.Error("stale preflight")
	}
	if _, err := a.Execute(ctx, p, "k"); !errors.Is(err, action.ErrNotApplied) || n != 0 {
		t.Errorf("writes=%d err=%v", n, err)
	}
	p.TargetVersion = "rv8"
	if pf, _ := a.Preflight(ctx, p); !pf.Allowed || pf.TargetVersion != "rv8" {
		t.Errorf("current version not pinned: %+v", pf)
	}
}

func TestProviderVersionCollection(t *testing.T) {
	k := actionKube(t, false, func(r *http.Request) (*http.Response, error) {
		switch r.URL.Path {
		case "/api/v1/nodes":
			return kubeResponse(200, `{"items":[{"metadata":{"name":"gpu","uid":"node1","resourceVersion":"v19"}}]}`)
		case "/apis/networking.istio.io/v1beta1/namespaces/prod/virtualservices":
			return kubeResponse(200, `{"items":[{"metadata":{"name":"app","namespace":"prod","uid":"mesh1","generation":14,"resourceVersion":"rv15"}}]}`)
		}
		return kubeResponse(200, `{"items":[]}`)
	})
	set, err := capability.NewSet(capability.Options{Tenant: "acme"}, k, newTraffic(TrafficConfig{}, k.k))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ id, collector, ref, pred, value string }{{"kubernetes", "topology", "node://gpu", "resource_version", "v19"}, {"traffic", "routes", "virtualservice://prod/app", "generation", "14"}} {
		rec := &recorder{}
		if err := set.CollectOnce(ctx, rec.env(), tc.id, tc.collector); err != nil {
			t.Error(err)
			continue
		}
		if f, ok := rec.fact(tc.ref, tc.pred); !ok || f.Value != tc.value {
			t.Errorf("missing %s/%s: %+v", tc.ref, tc.pred, f)
		}
	}
}

func TestServingScalePinnedPhysicalTarget(t *testing.T) {
	writes := 0
	k := actionKube(t, false, func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodPatch {
			writes++
		}
		if data := gpuFixture(r.URL.Path); data != "" {
			return kubeResponse(200, data)
		}
		body := strings.Replace(deploymentSnapshot, `"spec":{"replicas":3`, `"status":{"observedGeneration":7,"replicas":3,"updatedReplicas":3,"availableReplicas":3},"spec":{"replicas":3`, 1)
		body = strings.Replace(body, `"uid":"uid-1"`, `"uid":"uid-1","annotations":{"sre-harness.io/replica-owner":"sre-harness"}`, 1)
		return kubeResponse(200, strings.Replace(body, `"name":"app"`, `"name":"app","resources":{"limits":{"nvidia.com/gpu":1}}`, 1))
	})
	service := InferenceService{Ref: "service://prod/model", Prefill: &ServingPool{Ref: "deployment://prod/pool", MaxReplicas: 6, MaxStep: 2}}
	i := &inference{k: k.k, pools: map[string]string{service.Prefill.Ref: service.Ref}, byRef: map[string]InferenceService{service.Ref: service}, order: []string{service.Ref}}
	a := &servingScale{i: i, pool: "prefill"}
	p := action.Plan{TargetRef: service.Prefill.Ref, TargetUID: "uid-1", TargetVersion: "7", Args: json.RawMessage(`{"replicas":4}`)}
	if pf, _ := a.Preflight(ctx, p); pf.Allowed {
		t.Fatal("missing GPU demand allowed")
	}
	service.GPUsPerReplica = 1
	i.byRef[service.Ref] = service
	client, err := capability.NewClient(capability.HTTPConfig{URL: "http://prom.test", HTTP: &http.Client{Transport: kubeRoundTrip(func(r *http.Request) (*http.Response, error) {
		v := int64(6)
		if r.URL.Query().Get("query") == "min(timestamp(DCGM_FI_DEV_GPU_UTIL))" {
			v = time.Now().Unix()
		}
		return kubeResponse(200, fmt.Sprintf(`{"status":"success","data":{"resultType":"vector","result":[{"value":[1,"%d"]}]}}`, v))
	})}})
	if err != nil {
		t.Fatal(err)
	}
	i.p = promAPI{client}
	if pf, _ := a.Preflight(context.Background(), p); !pf.Allowed || pf.TargetVersion != "7" {
		t.Errorf("physical target: %+v", pf)
	}
	service.Selector = `namespace="prod"`
	service.Ingress = ingressTestService(IngressModeEnforce, IngressStratum{ID: "west", Selector: `region="west"`}).Ingress
	if err := service.validateIngress(); err != nil {
		t.Fatal(err)
	}
	i.byRef[service.Ref] = service
	for _, failure := range []string{"zero", "missing-region", "no-rollback", "stale"} {
		service.Prefill.MinReplicas = 1
		if failure == "no-rollback" {
			service.Prefill.MinReplicas = 4
		}
		metrics, err := capability.NewClient(capability.HTTPConfig{URL: "http://prom.test", HTTP: &http.Client{Transport: kubeRoundTrip(func(r *http.Request) (*http.Response, error) {
			query := r.URL.Query().Get("query")
			value := "6"
			if strings.Contains(query, "satisfied") {
				value = "0.95"
			}
			if strings.Contains(query, "timestamp(") {
				value = strconv.FormatInt(time.Now().Unix(), 10)
			}
			if failure == "zero" && strings.Contains(query, "gateway_requests_total") {
				value = "0"
			}
			if failure == "stale" && strings.Contains(query, "gateway_") && strings.Contains(query, "timestamp(") {
				value = "1"
			}
			if failure == "missing-region" && strings.Contains(query, "west") {
				return kubeResponse(200, `{"status":"success","data":{"resultType":"vector","result":[]}}`)
			}
			return kubeResponse(200, fmt.Sprintf(`{"status":"success","data":{"resultType":"vector","result":[{"value":[1,"%s"]}]}}`, value))
		})}})
		if err != nil {
			t.Fatal(err)
		}
		i.p = promAPI{metrics}
		if pf, err := a.Preflight(ctx, p); err != nil || pf.Allowed {
			t.Errorf("%s approval: %+v %v", failure, pf, err)
		}
		if _, err := a.Execute(ctx, p, "after-approval"); !errors.Is(err, action.ErrNotApplied) || writes != 0 {
			t.Fatalf("%s after approval: %v, writes %d", failure, err, writes)
		}
		if failure == "no-rollback" {
			if err := i.p.checkIngress(ctx, service.Ingress, true); !errors.Is(err, action.ErrNotApplied) {
				t.Fatal("scale-in allowed despite regional degradation", err)
			}
		}
	}
	service.Prefill.MinReplicas = 1
	for _, change := range []func(*action.Plan){func(p *action.Plan) { p.TargetVersion = "6" }, func(p *action.Plan) { p.TargetUID = "old" }, func(p *action.Plan) { p.TargetRef = service.Ref }} {
		stale := p
		change(&stale)
		if _, err := a.Execute(ctx, stale, "k"); !errors.Is(err, action.ErrNotApplied) || writes != 0 {
			t.Fatalf("stale write: %v %d", err, writes)
		}
	}
}

func TestProviderWritesRequirePins(t *testing.T) {
	writes := 0
	k := actionKube(t, false, func(r *http.Request) (*http.Response, error) {
		if r.Method != http.MethodGet {
			writes++
		}
		return kubeResponse(200, `{"metadata":{"uid":"one","generation":1,"resourceVersion":"1"},"spec":{"http":[{"route":[{"destination":{"host":"a"},"weight":50},{"destination":{"host":"b"},"weight":50}]}]}}`)
	})
	for _, tc := range []struct {
		exec action.Executor
		ref  string
		args json.RawMessage
	}{
		{&nodeCordon{k}, "node://gpu", json.RawMessage(`{}`)},
		{&trafficShift{newTraffic(TrafficConfig{}, k.k)}, "virtualservice://prod/llama", json.RawMessage(`{"weights":{"a":60,"b":40}}`)},
	} {
		for _, p := range []action.Plan{{TargetVersion: "1"}, {TargetUID: "one"}} {
			p.TargetRef, p.Args = tc.ref, tc.args
			if _, err := tc.exec.Execute(ctx, p, "key"); !errors.Is(err, action.ErrNotApplied) || writes > 0 {
				t.Errorf("%s unpinned writes=%d err=%v", tc.ref, writes, err)
			}
		}
	}
}

func TestPoolGPUAccounting(t *testing.T) {
	s := InferenceService{Ref: "service://prod/model", Prefill: &ServingPool{Ref: "deployment://prod/prompt"}, Decode: &ServingPool{Ref: "deployment://prod/token"}, Cost: &CostModel{GPUHourUSD: 4}}
	for _, q := range []string{"gpu_count", "hourly_cost_usd"} {
		expr, err := s.expr(q)
		if err != nil || !strings.Contains(expr, "prompt-") || !strings.Contains(expr, "token-") || strings.Contains(expr, "model-") {
			t.Errorf("pool cost %s %v", expr, err)
		}
	}
}

func TestServingPoolContractTracksConfiguration(t *testing.T) {
	pool := &ServingPool{Ref: "deployment://prod/prompt", Selector: `role="prefill"`, MaxReplicas: 8}
	cfg := Config{Tenant: "acme", Kubernetes: &KubernetesConfig{HTTPConfig: capability.HTTPConfig{URL: "http://kube.test"}, Namespaces: []string{"prod"}},
		AIInfra: &AIInfraConfig{Prometheus: capability.HTTPConfig{URL: "http://prom.test"}, Inference: []InferenceService{{Ref: "service://prod/model", Engine: "vllm", TTFTSLO: 1, Selector: `namespace="prod"`, Prefill: pool}}}}
	build := func() string {
		set, err := Build(cfg, capability.Options{})
		if err != nil {
			t.Fatal(err)
		}
		for _, ex := range set.Actions() {
			if d := ex.Descriptor(); d.Name == "serving.scale_prefill" {
				return d.ContractHash()
			}
		}
		t.Fatal("missing pool action")
		return ""
	}
	hash := build()
	if hash != build() || pool.MaxStep != 0 {
		t.Fatal("registration must be deterministic and leave caller configuration intact")
	}
	pool.MaxReplicas++
	if hash == build() {
		t.Fatal("changed pool guard kept the previous approval contract")
	}
	cfg.AIInfra.Inference[0].Decode = pool
	if _, err := Build(cfg, capability.Options{}); err == nil {
		t.Fatal("ambiguous pool ownership accepted")
	}
}

func TestManagedPoolRejectsGenericScale(t *testing.T) {
	writes := 0
	k := actionKube(t, false, func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodPatch {
			writes++
		}
		return kubeResponse(200, deploymentSnapshot)
	})
	svc := InferenceService{Ref: "service://prod/model", Engine: "vllm", Selector: `namespace="prod"`, TTFTSLO: 1, GPUsPerReplica: 1, Decode: &ServingPool{Ref: "deployment://prod/tokens", Selector: `role="decode"`, MaxReplicas: 10}}
	set, err := Build(Config{Tenant: "tenant", Kubernetes: &k.cfg, AIInfra: &AIInfraConfig{Prometheus: capability.HTTPConfig{URL: "http://prom.test"}, Inference: []InferenceService{svc}}}, capability.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for _, ex := range set.Actions() {
		if ex.Descriptor().Name != "deployment.scale" {
			continue
		}
		p := plan("deployment.scale", svc.Decode.Ref, map[string]int{"replicas": 4})
		p.TargetUID, p.TargetVersion = "uid-1", "7"
		if pf, _ := ex.Preflight(ctx, p); pf.Allowed {
			t.Fatal("generic scale bypasses managed pool")
		}
		if _, err := ex.Execute(ctx, p, p.EffectKey); !errors.Is(err, action.ErrNotApplied) || writes != 0 {
			t.Fatalf("writes=%d err=%v", writes, err)
		}
		p.TargetRef = "deployment://prod/other"
		if pf, _ := ex.Preflight(ctx, p); !pf.Allowed {
			t.Fatalf("unrelated deployment blocked: %+v", pf)
		}
		return
	}
	t.Fatal("deployment.scale missing")
}
