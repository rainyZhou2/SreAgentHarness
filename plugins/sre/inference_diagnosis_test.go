package sre

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/action/actiontest"
	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/quota"
)

func f64(v float64) *float64 { return &v }

func TestInferenceSGLangInterTokenLatencyIsSeparateFromTPOT(t *testing.T) {
	s := InferenceService{Engine: "sglang", Selector: `job="beijing"`}
	expr, err := s.expr("itl_p95")
	if err != nil || !strings.Contains(expr, `rate(sglang:inter_token_latency_seconds_bucket{job="beijing"}[5m])`) ||
		!strings.Contains(expr, "min(timestamp(sglang:inter_token_latency_seconds_bucket") {
		t.Fatalf("native inter-token histogram: %s, %v", expr, err)
	}
	s.Metrics = map[string]string{"itl": "token_gap_bucket", "tpot": "per_request_bucket"}
	for query, want := range map[string]string{"itl_p95": "token_gap_bucket", "tpot_p95": "per_request_bucket"} {
		expr, err := s.expr(query)
		if err != nil || !strings.Contains(expr, "rate("+want+"{") {
			t.Errorf("%s: %s, %v", query, expr, err)
		}
	}
}

func TestInferenceSGLangCollectorDoesNotInferTPOTFromTokenGaps(t *testing.T) {
	var checkedTPOT bool
	transport := kubeRoundTrip(func(r *http.Request) (*http.Response, error) {
		if strings.Contains(r.URL.Query().Get("query"), "sglang:time_per_output_token_seconds_bucket") {
			checkedTPOT = true
		}
		result := ""
		if strings.Contains(r.URL.Query().Get("query"), "sglang:inter_token_latency_seconds_bucket") {
			if !checkedTPOT {
				t.Error("optional token gap query consumed the shared deadline before the configured TPOT check")
			}
			result = `{"value":[1,"0.081"]}`
		}
		return kubeResponse(200, `{"status":"success","data":{"resultType":"vector","result":[`+result+`]}}`)
	})
	svc := InferenceService{Engine: "sglang", Ref: "service://prod/chat", Selector: `job="chat"`, TTFTSLO: .5, TPOTSLO: .05}
	set, err := Build(Config{Tenant: "acme", AIInfra: &AIInfraConfig{
		Prometheus: capability.HTTPConfig{URL: "http://prom.test", HTTP: &http.Client{Transport: transport}},
		Inference:  []InferenceService{svc},
	}}, capability.Options{})
	if err != nil {
		t.Fatal(err)
	}
	rec := &recorder{}
	if err := set.CollectOnce(t.Context(), rec.env(), "inference", "serving"); err != nil {
		t.Fatal(err)
	}
	if f, ok := rec.fact(svc.Ref, "itl_p95_seconds"); !ok || f.Value != "0.081" {
		t.Fatalf("missing token gap measurement: %+v", f)
	}
	for _, name := range []string{"tpot_p95_seconds", "tpot_slo", "ttft_slo"} {
		if f, ok := rec.fact(svc.Ref, name); ok {
			t.Errorf("unmeasured latency produced a fact: %+v", f)
		}
	}
	if len(rec.events) != 0 {
		t.Errorf("token gaps triggered an unrelated SLO alert: %+v", rec.events)
	}
}

func TestInferenceNoPrefillAttributionWithoutBreachAndHeadroom(t *testing.T) {
	s := InferenceService{TTFTSLO: .5, QueueLimit: 2}
	for name, snap := range map[string]snapshot{
		"no telemetry":            {},
		"invalid queue":           {TTFTp95: f64(.8), Queue: f64(-1), KVCache: f64(.1)},
		"invalid KV":              {TTFTp95: f64(.8), Queue: f64(5), KVCache: f64(-1)},
		"recovered":               {TTFTp95: f64(.04), Queue: f64(0), KVCache: f64(.3)},
		"at threshold":            {TTFTp95: f64(.5), Queue: f64(0), KVCache: f64(.3)},
		"missing queue":           {TTFTp95: f64(.8), KVCache: f64(.3)},
		"missing KV":              {TTFTp95: f64(.8), Queue: f64(0)},
		"backlog with unknown KV": {TTFTp95: f64(.8), Queue: f64(8)},
		"KV saturated":            {TTFTp95: f64(.8), Queue: f64(0), KVCache: f64(.96)},
	} {
		d := diagnose(s, snap, nil)
		if d.Cause != "" || d.Suggested != "" || len(d.Evidence) == 0 {
			t.Errorf("%s: unsupported attribution or missing evidence: %+v", name, d)
		}
	}
}

// §14.4: TTFT is governed by prefill, TPOT by decode. The diagnosis tells
// the two apart and names the pool to scale.
func TestDiagnosePrefillVersusDecode(t *testing.T) {
	s := InferenceService{Ref: "deployment://prod/llama", QueueLimit: 16, TTFTSLO: 0.5, TPOTSLO: 0.05,
		Prefill: &ServingPool{Ref: "deployment://prod/llama-prefill"}, Decode: &ServingPool{Ref: "deployment://prod/llama-decode"}}
	d := diagnose(s, snapshot{TTFTp95: f64(1.4), TPOTp95: f64(0.03), PrefillQueue: f64(40), DecodeQueue: f64(1)}, nil)
	if d.Cause != "prefill_saturation" || !strings.Contains(d.Suggested, "serving.scale_prefill") {
		t.Fatalf("prefill backlog: %+v", d)
	}
	d = diagnose(s, snapshot{TTFTp95: f64(1.4), TPOTp95: f64(0.12), PrefillQueue: f64(40), DecodeQueue: f64(30)}, nil)
	if d.Cause != "decode_backpressure" || !strings.Contains(d.Suggested, "serving.scale_decode") {
		t.Fatalf("a TPOT breach is a decode problem even with a prefill queue: %+v", d)
	}
	// Without PD signals the single-pool classification still applies.
	d = diagnose(InferenceService{QueueLimit: 16}, snapshot{Queue: f64(30), KVCache: f64(0.95)}, nil)
	if d.Cause != "kv_cache_pressure" {
		t.Fatalf("fallback: %+v", d)
	}
	// A GPU fault outranks every capacity reading.
	d = diagnose(s, snapshot{PrefillQueue: f64(40)}, []*gpuRow{{Host: "n1", Index: "0", XID: 79}})
	if d.Cause != "gpu_fault" {
		t.Fatalf("gpu fault: %+v", d)
	}
	spec := InferenceSuccess(InferenceService{Ref: "deployment://prod/llama", TTFTSLO: 0.5, TPOTSLO: 0.05,
		Cost: &CostModel{GPUHourUSD: 4, MaxHourlyUSD: 64}})
	if err := spec.Normalize(); err != nil || len(spec.AllOf) != 3 {
		t.Fatalf("success spec must cover latency and cost: %d %v", len(spec.AllOf), err)
	}
}

// PR-19: pool scaling is bounded, needs idle GPUs and stays inside the
// cost budget; it passes the executor contract.
func TestServingScalePoolGuardsAndContract(t *testing.T) {
	var mu sync.Mutex
	freeGPUs, usedGPUs, queue := 8.0, 6.0, 0.0
	var evaluationTime string
	prom := serve(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		q := r.URL.Query().Get("query")
		v := -1.0
		switch {
		case strings.HasPrefix(q, "timestamp(DCGM_FI_DEV_GPU_UTIL"):
			evaluationTime = r.URL.Query().Get("time")
			writeJSON(w, gpuTestResponse(r, int(freeGPUs)))
			return
		case strings.HasPrefix(q, "count(DCGM_FI_DEV_GPU_UTIL"):
			if evaluationTime == "" || evaluationTime != r.URL.Query().Get("time") {
				t.Error("usage and freshness queries have different evaluation times")
			}
			v = usedGPUs
		case strings.Contains(q, `role="prefill"`):
			v = queue
		}
		result := []map[string]any{}
		if v >= 0 {
			sample := vec(fmt.Sprint(v), map[string]string{})
			if at := r.URL.Query().Get("time"); at != "" {
				sample["value"] = []any{json.Number(at), fmt.Sprint(v)}
			}
			result = append(result, sample)
		}
		writeJSON(w, map[string]any{"status": "success", "data": map[string]any{"resultType": "vector", "result": result}})
	})
	fk := &fakeKube{gpus: 2}
	reset := func() {
		fk.mu.Lock()
		fk.image, fk.gen, fk.anno, fk.patches, fk.queries = "checkout:v2", 7, map[string]string{revisionAnno: "2", replicaOwner: "sre-harness"}, nil, nil
		fk.replicas = 3
		fk.mu.Unlock()
		mu.Lock()
		freeGPUs, usedGPUs, queue = 8, 6, 20
		mu.Unlock()
	}
	reset()
	fl := &faulty{next: fk.handler}
	ksrv := serve(t, fl.handler)
	off := false
	set, err := Build(Config{Tenant: "acme",
		Kubernetes: &KubernetesConfig{HTTPConfig: capability.HTTPConfig{URL: ksrv.URL}, Namespaces: []string{"prod"}, DryRun: &off},
		AIInfra: &AIInfraConfig{Prometheus: capability.HTTPConfig{URL: prom.URL}, Inference: []InferenceService{{
			Ref: "deployment://prod/llama", Engine: "sglang", Selector: `namespace="prod"`, TTFTSLO: 0.5, GPUsPerReplica: 2,
			Cost:    &CostModel{GPUHourUSD: 4, MaxHourlyUSD: 48},
			Prefill: &ServingPool{Ref: "deployment://prod/checkout", Selector: `namespace="prod",role="prefill"`, MinReplicas: 2, MaxReplicas: 8},
		}}}}, capability.Options{})
	if err != nil {
		t.Fatal(err)
	}
	reg := action.NewRegistry()
	var scale action.Executor
	for _, a := range set.Actions() {
		_ = reg.Register(a)
		if a.Descriptor().Name == "serving.scale_prefill" {
			scale = a
		}
	}
	if scale == nil {
		t.Fatal("serving.scale_prefill is not registered")
	}
	for _, a := range set.Actions() {
		if a.Descriptor().Name == "serving.scale_decode" {
			t.Fatal("serving.scale_decode must not exist without a decode pool")
		}
	}
	mk := func(replicas int, key string) action.Plan {
		p := plan("serving.scale_prefill", "deployment://prod/checkout", map[string]int{"replicas": replicas})
		p.EffectKey, p.TargetUID, p.TargetVersion = key, "checkout-uid", "7"
		return p
	}
	refused := func(name string, p action.Plan, want string) {
		t.Helper()
		pf, err := scale.Preflight(ctx, p)
		if err != nil || pf.Allowed || !strings.Contains(strings.Join(pf.Reasons, " "), want) {
			t.Errorf("%s: allowed=%v reasons=%v err=%v", name, pf.Allowed, pf.Reasons, err)
		}
	}
	// The pool runs 3 replicas (the fake deployment), 2 GPUs each.
	refused("above the pool maximum", mk(9, "a"), "within [2, 8]")
	refused("below the pool minimum", mk(1, "b"), "within [2, 8]")
	refused("more than one step", mk(6, "c"), "exceeds 2 replicas per action")
	refused("logical target", plan("serving.scale_prefill", "deployment://prod/llama", map[string]int{"replicas": 4}), "not a configured prefill pool")
	mu.Lock()
	freeGPUs = 1
	mu.Unlock()
	refused("no idle GPUs", mk(4, "d"), "idle GPUs")
	mu.Lock()
	freeGPUs, usedGPUs = 8, -1
	mu.Unlock()
	refused("missing usage", mk(4, "missing"), "current GPU count")
	mu.Lock()
	freeGPUs, usedGPUs = 8, 10 // (10 + 4) GPUs x $4 = $56 > $48
	mu.Unlock()
	refused("over the cost budget", mk(5, "e"), "hourly cost would be")
	mu.Lock()
	usedGPUs, queue = 6, 20
	mu.Unlock()
	refused("scale-in while backed up", mk(2, "f"), "queued requests")
	if len(fk.patches) != 0 {
		t.Fatalf("a refused scaling patched the deployment %d time(s)", len(fk.patches))
	}

	pf, err := scale.Preflight(ctx, mk(4, "budget"))
	if err != nil || len(pf.Resources) != 2 || pf.Resources[0].Units != 2 || pf.Resources[0].Available != 8 ||
		pf.Resources[1].Units != 8_000_000 || pf.Resources[1].Available != 24_000_000 || pf.Resources[1].Scope != "deployment://prod/llama" {
		t.Fatalf("bad scale quote %+v %v", pf, err)
	}
	needs, err := quota.Demands(pf.Resources)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := scale.Execute(ctx, mk(4, "missing"), "missing"); err == nil {
		t.Fatal("unreserved scale-out accepted")
	}
	mu.Lock()
	freeGPUs = 0
	mu.Unlock()
	approved := mk(4, "approved")
	approved.Resources, approved.ResolvedEffectHash = needs, pf.ResolvedEffectHash
	if _, err := scale.Preflight(ctx, approved); !errors.Is(err, quota.ErrExhausted) {
		t.Fatalf("fully allocated devices should wait for capacity: %v", err)
	}
	reset()
	n := 0
	rep := actiontest.Certify(t, actiontest.Case{Executor: scale, Registry: reg, Inject: fl.inject, Reset: reset,
		Plan: func() action.Plan {
			n++
			p := mk(4, fmt.Sprintf("scale-%d", n))
			p.Resources, p.ResolvedEffectHash = needs, pf.ResolvedEffectHash
			return p
		},
		State: func() string {
			fk.mu.Lock()
			defer fk.mu.Unlock()
			return fmt.Sprintf("gen=%d patches=%d", fk.gen, len(fk.patches))
		},
		Stale: func() { fk.mu.Lock(); fk.gen++; fk.mu.Unlock() },
		ViolateGuard: func() {
			mu.Lock()
			freeGPUs = 0
			mu.Unlock()
		}})
	if len(rep.Checked) < 6 {
		t.Fatalf("contract checks: %v skipped: %v", rep.Checked, rep.Skipped)
	}
	reset()
	original := mk(4, "restore-origin")
	original.Resources, original.ResolvedEffectHash = needs, pf.ResolvedEffectHash
	data, err := scale.Execute(ctx, original, original.EffectKey)
	if err != nil {
		t.Fatal(err)
	}
	rec := action.Record{Plan: original, Result: data}
	planner := scale.(action.CompensationPlanner)
	undo, err := planner.PlanCompensation(ctx, rec)
	if err != nil || string(undo.Args) != `{"replicas":3}` || undo.TargetVersion != "8" {
		t.Fatalf("restore %+v %v", undo, err)
	}
	refused("cooldown", func() action.Plan { p := mk(5, "early"); p.TargetVersion = "8"; return p }(), "cooldown")
	mu.Lock()
	queue = 0
	mu.Unlock()
	restore := mk(3, "restore-key")
	restore.TargetVersion, restore.CompensatesID, restore.RestoreEffectKey = undo.TargetVersion, original.ID, original.EffectKey
	if _, err := scale.Execute(ctx, restore, restore.EffectKey); err != nil {
		t.Fatal(err)
	}
	if _, err := planner.PlanCompensation(ctx, rec); err == nil {
		t.Fatal("reused stale receipt")
	}
}
