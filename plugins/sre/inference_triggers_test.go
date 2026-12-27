package sre

import (
	"context"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/api"
	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/localstore"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/plugin"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/work"
	"go-sre-harness/internal/workengine"
)

func TestTPOTOnlyAndStreamBreakTriggersAndParallelIncidentOption(t *testing.T) {
	ttft := "0.22"   // within TTFT SLO (0.5s)
	tpot := "0.08"   // breaches TPOT SLO (0.05s)
	breaks := "0.03" // breaches StreamBreakSLO (0.01)
	reqRate := "100" // 100 req/s -> ratio = 0.03 / 100 = 0.0003? Wait: stream_break_ratio is rate(breaks)/rate(ttft_count)
	// Set rate(breaks) = 3.0 and rate(ttft_count) = 100 -> ratio = 0.03 > 0.01.
	breaks = "3.0"

	transport := kubeRoundTrip(func(r *http.Request) (*http.Response, error) {
		q := r.URL.Query().Get("query")
		val := "0"
		switch {
		case strings.Contains(q, "time_to_first_token_seconds_bucket"):
			val = ttft
		case strings.Contains(q, "time_to_first_token_seconds_count"):
			val = reqRate
		case strings.Contains(q, "time_per_output_token_seconds_bucket"):
			val = tpot
		case strings.Contains(q, "stream_aborts_total") && strings.Contains(q, "clamp_max"):
			val = "0.03"
		case strings.Contains(q, "stream_aborts_total"):
			val = breaks
		case strings.Contains(q, "num_requests_waiting"):
			val = "2"
		case strings.Contains(q, "num_requests_running"):
			val = "8"
		case strings.Contains(q, "gpu_cache_usage_perc"):
			val = "0.5"
		case strings.Contains(q, "generation_tokens_total"):
			val = "1200"
		}
		return kubeResponse(200, `{"status":"success","data":{"resultType":"vector","result":[{"value":[1,"`+val+`"]}]}}`)
	})

	svc := InferenceService{
		Ref:            "service://prod/chat",
		Engine:         "vllm",
		Selector:       `namespace="prod",model_name="chat"`,
		TTFTSLO:        0.5,
		TPOTSLO:        0.05,
		StreamBreakSLO: 0.01,
		Metrics:        map[string]string{"stream_breaks": "vllm:stream_aborts_total"},
		Decode:         &ServingPool{Ref: "deployment://prod/chat-decode", Selector: `role="decode"`, MaxReplicas: 8},
	}

	dry := true
	kubeTransport := kubeRoundTrip(func(r *http.Request) (*http.Response, error) {
		return kubeResponse(200, `{"items":[]}`)
	})

	set, err := Build(Config{
		Tenant: "acme",
		Kubernetes: &KubernetesConfig{
			HTTPConfig: capability.HTTPConfig{URL: "http://kube.test", HTTP: &http.Client{Transport: kubeTransport}},
			Namespaces: []string{"prod"},
			DryRun:     &dry,
		},
		AIInfra: &AIInfraConfig{
			Prometheus:       capability.HTTPConfig{URL: "http://prom.test", HTTP: &http.Client{Transport: transport}},
			ParallelIncident: true,
			Inference:        []InferenceService{svc},
		},
	}, capability.Options{})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Collect while TTFT is healthy (0.22 <= 0.5) -> must emit independent TPOT breach and stream_break events.
	rec := &recorder{}
	if err := set.CollectOnce(context.Background(), rec.env(), "inference", "serving"); err != nil {
		t.Fatal(err)
	}
	seenTypes := map[string]bool{}
	for _, ev := range rec.events {
		seenTypes[ev.Type] = true
	}
	if seenTypes["inference.ttft_breach"] {
		t.Fatalf("TTFT is healthy, must not emit ttft_breach: %+v", rec.events)
	}
	if !seenTypes["inference.tpot_breach"] || !seenTypes["inference.stream_break"] {
		t.Fatalf("expected independent tpot_breach and stream_break events, got %+v", rec.events)
	}
	if f, ok := rec.fact(svc.Ref, "tpot_slo"); !ok || f.Value != "breach" {
		t.Fatalf("expected tpot_slo=breach fact, got %+v", f)
	}
	if f, ok := rec.fact(svc.Ref, "stream_break_slo"); !ok || f.Value != "breach" {
		t.Fatalf("expected stream_break_slo=breach fact, got %+v", f)
	}

	// 2. Verify recovery goal includes both tpot and stream_breaks objectives.
	spec := InferenceSuccess(svc)
	if err := spec.Normalize(); err != nil {
		t.Fatal(err)
	}
	hasObj := func(id string) bool {
		for _, o := range spec.AllOf {
			if o.ID == id {
				return true
			}
		}
		return false
	}
	if !hasObj("ttft") || !hasObj("tpot") || !hasObj("stream_breaks") {
		t.Fatalf("InferenceSuccess missing tpot or stream_breaks objectives: %+v", spec.AllOf)
	}
	// If stream_break_ratio violates SLO, verdict is NOT_SATISFIED even when TTFT & TPOT pass.
	samples := recoverySamples{"ttft_p95": 0.2, "tpot_p95": 0.03, "stream_break_ratio": 0.03}
	verdict := (&outcome.Evaluator{Metrics: outcome.MetricSourceMap{"inference": samples}}).Evaluate(ctx, spec, outcome.Input{Now: time.Now()})
	if verdict.RawVerdict != outcome.NotSatisfied {
		t.Fatalf("stream_break_ratio breach must fail outcome: %+v", verdict)
	}

	// 3. ParallelIncident=true routes TPOT/stream events into "inference-incident" and spawns
	// parallel mitigation (with bound pool target) + read-only RCA children.
	dir := t.TempDir()
	ks, err := localstore.Open(filepath.Join(dir, "kernel.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer ks.Close()
	cpStore, err := cpsql.OpenSharedSQLite(t.Context(), ks.SQLite())
	if err != nil {
		t.Fatal(err)
	}
	defer cpStore.Close()

	engine, err := workengine.New(workengine.Options{
		Store: cpStore, SharedActivation: ks.AuthorizedActivation(cpStore.CheckSharedActivation),
		Server:     &api.Server{Store: ks},
		Extensions: []plugin.WorkExtension{set},
		Owner:      "worker-1",
		Flags: workengine.Flags{
			Actions:      true,
			ActionDryRun: true,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	var tpotEv = rec.events[0]
	for _, ev := range rec.events {
		if ev.Type == "inference.tpot_breach" {
			tpotEv = ev
			break
		}
	}
	tpotEv.TenantID = "acme"
	ingested, _, err := engine.Ingestor.Ingest(ctx, tpotEv)
	if err != nil || ingested.WorkID == "" {
		t.Fatalf("ingest tpot_breach: err=%v res=%+v", err, ingested)
	}
	parent, err := cpStore.GetWork(ctx, "acme", ingested.WorkID)
	if err != nil {
		t.Fatal(err)
	}
	if parent.Template.ID != "inference-incident" {
		t.Fatalf("ParallelIncident=true must route to inference-incident, got %s", parent.Template.ID)
	}
	// Tick orchestrator once to spawn parallel children (mitigation + rca).
	if _, err := engine.Orch.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Orch.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	children, err := cpStore.Children(ctx, "acme", parent.ID)
	if err != nil || len(children) != 2 {
		t.Fatalf("expected 2 parallel children (mitigation + rca), got %d err=%v", len(children), err)
	}
	var mitChild, rcaChild *work.Work
	for idx := range children {
		switch children[idx].Goal.Labels["child_key"] {
		case "mitigation":
			mitChild = &children[idx]
		case "rca":
			rcaChild = &children[idx]
		}
	}
	if mitChild == nil || rcaChild == nil {
		t.Fatalf("missing mitigation or rca child: %+v", children)
	}
	if rcaChild.Goal.Constraints.ProductionWrites != work.WritesForbidden {
		t.Fatalf("rca child must forbid production writes: %+v", rcaChild.Goal.Constraints)
	}
	// Mitigation child must have bound serving.scale_decode target to deployment://prod/chat-decode.
	boundTarget := ""
	for _, st := range mitChild.Template.Stages {
		if st.ID == "mitigate" && st.Action != nil {
			boundTarget = st.Action.TargetByAction["serving.scale_decode"].Target
		}
	}
	if boundTarget != "deployment://prod/chat-decode" {
		t.Fatalf("mitigation child did not bind serving.scale_decode target: %q (stages=%+v)", boundTarget, mitChild.Template.Stages)
	}
}
