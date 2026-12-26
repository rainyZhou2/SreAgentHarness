package sre

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/outcome"
)

func ingressTestService(mode string, strata ...IngressStratum) InferenceService {
	return InferenceService{
		Ref:        "service://prod/chat",
		Engine:     "vllm",
		Selector:   `namespace="prod",model_name="chat"`,
		TTFTSLO:    0.5,
		TPOTSLO:    0.05,
		QueueLimit: 4,
		Ingress: &IngressConfig{
			TotalMetric:       "gateway_requests_total",
			SatisfiedMetric:   "gateway_satisfied_requests_total",
			CanceledMetric:    "gateway_user_canceled_total",
			MinSatisfiedRatio: 0.99,
			MinEffectiveRPS:   1.0,
			Mode:              mode,
			Strata:            strata,
		},
	}
}

// TestCounterexampleA_GatewayRejectionDistinguished verifies §6.1 Counterexample A:
// both natural off-peak (10 eff/s, 10 sat/s) and gateway shedding (1000 eff/s,
// 990 rejected/s, 10 sat/s) have identical healthy backend observations
// (TTFT p95 0.34s, TPOT p95 0.031s, queue 1, ttft_request_rate 10/s).
// Legacy backend recovery satisfies both; ingress acceptance satisfies off-peak
// (100%) and rejects gateway shedding (1%).
func TestCounterexampleA_GatewayRejectionDistinguished(t *testing.T) {
	s := ingressTestService(IngressModeEnforce)
	legacy := recoveryGoal(s)
	ingress, err := IngressRecoveryGoal(s)
	if err != nil {
		t.Fatal(err)
	}
	if err := legacy.Normalize(); err != nil {
		t.Fatal(err)
	}
	if err := ingress.Normalize(); err != nil {
		t.Fatal(err)
	}

	offPeak := recoverySamples{
		"ttft_p95":                0.34,
		"tpot_p95":                0.031,
		"queue_depth":             1,
		"ttft_request_rate":       10,
		"ingress_effective_rps":   10,
		"ingress_satisfied_ratio": 1.0,
	}
	gatewayShedding := recoverySamples{
		"ttft_p95":                0.34,
		"tpot_p95":                0.031,
		"queue_depth":             1,
		"ttft_request_rate":       10,
		"ingress_effective_rps":   1000,
		"ingress_satisfied_ratio": 0.01,
	}

	now := time.Now().UTC()
	evalOffPeak := (&outcome.Evaluator{Metrics: outcome.MetricSourceMap{"inference": offPeak}})
	evalShedding := (&outcome.Evaluator{Metrics: outcome.MetricSourceMap{"inference": gatewayShedding}})

	if got := evalOffPeak.Evaluate(ctx, legacy, outcome.Input{Now: now}); got.RawVerdict != outcome.Satisfied {
		t.Fatalf("legacy off-peak: %s (%v)", got.RawVerdict, got.Reasons)
	}
	if got := evalShedding.Evaluate(ctx, legacy, outcome.Input{Now: now}); got.RawVerdict != outcome.Satisfied {
		t.Fatalf("legacy shedding expected blind spot SATISFIED, got %s", got.RawVerdict)
	}

	if got := evalOffPeak.Evaluate(ctx, ingress, outcome.Input{Now: now}); got.RawVerdict != outcome.Satisfied {
		t.Fatalf("ingress off-peak must pass: %s (%v)", got.RawVerdict, got.Reasons)
	}
	shedVerdict := evalShedding.Evaluate(ctx, ingress, outcome.Input{Now: now})
	if shedVerdict.RawVerdict != outcome.NotSatisfied {
		t.Fatalf("ingress shedding must fail: %s (%v)", shedVerdict.RawVerdict, shedVerdict.Reasons)
	}
	if !strings.Contains(strings.Join(shedVerdict.Reasons, "\n"), "ingress_satisfied_ratio") {
		t.Fatalf("expected ingress_satisfied_ratio failure reason: %v", shedVerdict.Reasons)
	}
}

func TestIngressMissingDataAndRegionalStrata(t *testing.T) {
	s := ingressTestService(IngressModeEnforce,
		IngressStratum{ID: "bj", TargetRef: "service://prod/chat-bj", Selector: `region="bj",model_name="chat"`},
		IngressStratum{ID: "sh", TargetRef: "service://prod/chat-sh", Selector: `region="sh",model_name="chat"`},
	)
	spec, err := IngressRecoveryGoal(s)
	if err != nil {
		t.Fatal(err)
	}
	if err := spec.Normalize(); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()

	// Missing ingress telemetry -> INCONCLUSIVE, never SATISFIED.
	missing := recoverySamples{"ttft_p95": 0.3, "tpot_p95": 0.03, "queue_depth": 1}
	if got := (&outcome.Evaluator{Metrics: outcome.MetricSourceMap{"inference": missing}}).Evaluate(ctx, spec, outcome.Input{Now: now}); got.RawVerdict != outcome.Inconclusive {
		t.Fatalf("missing ingress must be INCONCLUSIVE, got %s", got.RawVerdict)
	}

	// Global ratio passes (e.g. 99.2%), but destination stratum sh degraded after traffic shift (92%).
	stratumDegraded := recoverySamples{
		"ttft_p95":                 0.3,
		"tpot_p95":                 0.03,
		"queue_depth":              1,
		"ingress_effective_rps":    500,
		"ingress_satisfied_ratio":  0.992,
		"ingress_stratum_ratio:bj": 0.998,
		"ingress_stratum_ratio:sh": 0.92,
	}
	got := (&outcome.Evaluator{Metrics: outcome.MetricSourceMap{"inference": stratumDegraded}}).Evaluate(ctx, spec, outcome.Input{Now: now})
	if got.RawVerdict != outcome.NotSatisfied || !strings.Contains(strings.Join(got.Reasons, "\n"), "stratum_sh") {
		t.Fatalf("localized stratum degradation must fail acceptance: %s (%v)", got.RawVerdict, got.Reasons)
	}

	// Both strata healthy -> SATISFIED.
	stratumDegraded["ingress_stratum_ratio:sh"] = 0.995
	if got := (&outcome.Evaluator{Metrics: outcome.MetricSourceMap{"inference": stratumDegraded}}).Evaluate(ctx, spec, outcome.Input{Now: now}); got.RawVerdict != outcome.Satisfied {
		t.Fatalf("healthy strata must satisfy: %s (%v)", got.RawVerdict, got.Reasons)
	}
}

func TestIngressShadowAndEnforceEventGoalBinding(t *testing.T) {
	prom := serve(t, func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, map[string]any{"status": "success", "data": map[string]any{"resultType": "matrix", "result": []any{}}})
	})

	shadowSvc := ingressTestService(IngressModeShadow,
		IngressStratum{ID: "tier_gold", Selector: `tier="gold",model_name="chat"`},
	)
	enforceSvc := ingressTestService(IngressModeEnforce)
	enforceSvc.Ref = "service://prod/chat-enforce"

	caps, err := newAIInfra(AIInfraConfig{
		Prometheus: capability.HTTPConfig{URL: prom.URL},
		Inference:  []InferenceService{shadowSvc, enforceSvc},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	inf := caps[0].(*inference)
	goals := inf.EventGoals()
	byKey := map[string]int{}
	for idx, g := range goals {
		byKey[g.Key.TemplateID+"|"+g.Key.Subject] = idx
	}
	shadowIdx, ok1 := byKey["inference-latency|service://prod/chat"]
	enforceIdx, ok2 := byKey["inference-latency|service://prod/chat-enforce"]
	if !ok1 || !ok2 {
		t.Fatalf("missing latency event goals: %+v", goals)
	}

	// Shadow mode: Success is legacy (has "traffic", no "ingress_satisfied_ratio"), Shadow is ingress.
	if goals[shadowIdx].Shadow == nil {
		t.Fatal("shadow mode must bind Shadow spec")
	}
	hasID := func(spec outcome.Spec, id string) bool {
		for _, o := range spec.AllOf {
			if o.ID == id {
				return true
			}
		}
		return false
	}
	if !hasID(goals[shadowIdx].Success, "traffic") || hasID(goals[shadowIdx].Success, "ingress_satisfied_ratio") {
		t.Fatalf("shadow mode altered authoritative spec: %+v", goals[shadowIdx].Success.AllOf)
	}
	if !hasID(*goals[shadowIdx].Shadow, "ingress_satisfied_ratio") || !hasID(*goals[shadowIdx].Shadow, "stratum_tier_gold") {
		t.Fatalf("shadow spec missing ingress objectives: %+v", goals[shadowIdx].Shadow.AllOf)
	}

	// Enforce mode: Success is ingress, Shadow is legacy.
	if goals[enforceIdx].Shadow == nil || !hasID(goals[enforceIdx].Success, "ingress_satisfied_ratio") || !hasID(*goals[enforceIdx].Shadow, "traffic") {
		t.Fatalf("enforce mode binding mismatch: success=%+v shadow=%+v", goals[enforceIdx].Success.AllOf, goals[enforceIdx].Shadow)
	}

	// Verify PromQL rendering excludes user-canceled requests and guards minimum RPS.
	configured := inf.byRef["service://prod/chat"]
	expr, err := configured.expr("ingress_satisfied_ratio")
	if err != nil {
		t.Fatal(err)
	}
	for _, piece := range []string{"gateway_satisfied_requests_total", "gateway_requests_total", "gateway_user_canceled_total", ">= 1"} {
		if !strings.Contains(expr, piece) {
			t.Fatalf("expr %q missing %q", expr, piece)
		}
	}

	// Validation rejects bad ingress configuration.
	bad := ingressTestService("unknown")
	if _, err := newAIInfra(AIInfraConfig{Prometheus: capability.HTTPConfig{URL: prom.URL}, Inference: []InferenceService{bad}}, nil); err == nil {
		t.Fatal("expected invalid mode error")
	}
	_ = http.StatusOK
}

func TestIncidentCompoundGatewayAndBackendFailure(t *testing.T) {
	s := ingressTestService(IngressModeEnforce, IngressStratum{ID: "west", Selector: `region="west"`})
	spec, err := IngressRecoveryGoal(s)
	if err != nil {
		t.Fatal(err)
	}
	if err := spec.Normalize(); err != nil {
		t.Fatal(err)
	}
	samples := recoverySamples{"ttft_p95": 1.2, "tpot_p95": 0.04, "queue_depth": 12, "ingress_effective_rps": 4, "ingress_satisfied_ratio": 0.995, "ingress_stratum_ratio:west": 0.35}
	ev := outcome.Evaluator{Metrics: outcome.MetricSourceMap{"inference": samples}}
	evaluate := func() outcome.Evaluation { return ev.Evaluate(ctx, spec, outcome.Input{Now: time.Now().UTC()}) }
	got := evaluate()
	if got.RawVerdict != outcome.NotSatisfied || !strings.Contains(strings.Join(got.Reasons, " "), "stratum_west") || !strings.Contains(strings.Join(got.Reasons, " "), "ttft") {
		t.Fatalf("compound failure missing from evidence: %v", got.Reasons)
	}
	samples["ttft_p95"], samples["queue_depth"] = 0.2, 1
	if evaluate().RawVerdict != outcome.NotSatisfied {
		t.Fatal("backend recovery hid regional failure")
	}
	samples["ingress_stratum_ratio:west"] = 1
	samples["ingress_effective_rps"] = 0
	if evaluate().RawVerdict == outcome.Satisfied {
		t.Fatal("zero demand accepted")
	}
	if err := s.validateIngress(); err != nil {
		t.Fatal(err)
	}
	expr := s.Ingress.ratioExpr(s.Ingress.Selector, s.Ingress.MinEffectiveRPS)
	if strings.Contains(expr, "clamp_max") || !strings.Contains(expr, "<= 1") {
		t.Fatal("inconsistent denominator can become a perfect score", expr)
	}
}

func TestIngressCounterAndServiceIsolation(t *testing.T) {
	s := ingressTestService(IngressModeEnforce, IngressStratum{ID: "west", Selector: `region="west"`})
	if err := s.validateIngress(); err != nil {
		t.Fatal(err)
	}
	expr, err := s.expr("ingress_stratum_ratio:west")
	if err != nil || !strings.Contains(expr, s.Selector+`,region="west"`) || strings.Contains(expr, "or vector(0)") || !strings.Contains(expr, "timestamp(") {
		t.Error(expr, err)
	}
	for _, edit := range []func(*IngressConfig){
		func(c *IngressConfig) { c.TotalMetric = c.SatisfiedMetric },
		func(c *IngressConfig) { c.CanceledMetric = c.TotalMetric },
	} {
		bad := s.clone()
		edit(bad.Ingress)
		if bad.validateIngress() == nil {
			t.Error("identical counters accepted")
		}
	}
}

func TestIngressRegionalTargetUsesOwningService(t *testing.T) {
	const target = "service://prod/chat-west"
	root := ingressTestService(IngressModeEnforce, IngressStratum{ID: "west", TargetRef: target, Selector: `region="west"`})
	prom := serve(t, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("query")
		if !strings.Contains(q, root.Selector+`,region="west"`) {
			t.Errorf("unexpected region expression: %s", q)
		}
		writeJSON(w, map[string]any{"status": "success", "data": map[string]any{"resultType": "matrix", "result": []any{}}})
	})
	cfg := AIInfraConfig{Prometheus: capability.HTTPConfig{URL: prom.URL}, Inference: []InferenceService{root}}
	caps, err := newAIInfra(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Now()
	q := outcome.MetricQuery{TargetRef: target, Query: "ingress_stratum_ratio:west", Start: at.Add(-time.Minute), End: at}
	if _, err := caps[0].(*inference).QueryRange(t.Context(), q); err != nil {
		t.Errorf("configured target: %v", err)
	}
	q.TargetRef = root.Ref
	if _, err := caps[0].(*inference).QueryRange(t.Context(), q); err == nil {
		t.Error("stratum read under an undeclared target")
	}
	region := ingressTestService(IngressModeEnforce, IngressStratum{ID: "west", Selector: `region="other"`})
	region.Ref = target
	cfg.Inference = append(cfg.Inference, region)
	if _, err := newAIInfra(cfg, nil); err == nil {
		t.Error("ambiguous regional metric accepted")
	}
}
