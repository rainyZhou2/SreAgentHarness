package sre

import (
	"strings"
	"testing"
)

func TestInferenceServingSamplesCheckUnderlyingScrapeTimes(t *testing.T) {
	s := InferenceService{Ref: "service://prod/chat", Engine: "sglang", Selector: `job="beijing"`, Metrics: map[string]string{
		"ttft": "custom_first_bucket", "stream_breaks": "interrupted_total",
	}}
	for query, metrics := range map[string][]string{
		"ttft_p95":              {"custom_first_bucket"},
		"ttft_p99":              {"custom_first_bucket"},
		"running":               {"sglang:num_running_reqs"},
		"kv_cache_usage":        {"sglang:token_usage"},
		"gen_tokens_per_s":      {"sglang:generation_tokens_total"},
		"prompt_tokens_per_s":   {"sglang:prompt_tokens_total"},
		"cache_hit_rate":        {"sglang:cache_hit_rate"},
		"stream_break_rate":     {"interrupted_total"},
		"tokens_per_gpu_second": {"sglang:generation_tokens_total"},
		"ttft_request_rate":     {"custom_first_count"},
		"queue_depth":           {"sglang:num_queue_reqs"},
		"tpot_p95":              {"sglang:time_per_output_token_seconds_bucket"},
		"e2e_p95":               {"sglang:e2e_request_latency_seconds_bucket"},
		"stream_break_ratio":    {"interrupted_total", "custom_first_count"},
	} {
		expr, err := s.expr(query)
		if err != nil {
			t.Fatal(err)
		}
		for _, metric := range metrics {
			guard := `min(timestamp(` + metric + `{job="beijing"})) >= time() - 60`
			if !strings.Contains(expr, guard) {
				t.Errorf("%s can use stale %s in %s", query, metric, expr)
			}
		}
	}
}

func TestInferenceCountersRequireLiveReplicas(t *testing.T) {
	svc := ingressTestService(IngressModeEnforce)
	if err := svc.validateIngress(); err != nil {
		t.Fatal(err)
	}
	for query, metric := range map[string]string{
		"ttft_request_rate":       "vllm:time_to_first_token_seconds_count",
		"ttft_p95":                "vllm:time_to_first_token_seconds_bucket",
		"ingress_effective_rps":   "gateway_requests_total",
		"ingress_satisfied_ratio": "gateway_satisfied_requests_total",
	} {
		expr, err := svc.expr(query)
		series := metric + "{" + svc.Selector + "}"
		if err != nil || !strings.Contains(expr, "rate("+series+"[5m]) and "+series) {
			t.Errorf("%s includes disappeared series: %s, %v", query, expr, err)
		}
	}
}

func TestInferenceFreshnessUsesEachPoolAndBothCacheCounters(t *testing.T) {
	s := InferenceService{Engine: "vllm", Selector: `job="chat"`,
		Prefill: &ServingPool{Ref: "deployment://prod/in", Selector: `role="in"`},
		Decode:  &ServingPool{Ref: "deployment://prod/out", Selector: `role="out"`},
		Cost:    &CostModel{GPUHourUSD: 4},
	}
	for query, parts := range map[string][]string{
		"cache_hit_rate": {`timestamp(vllm:gpu_prefix_cache_hits_total{job="chat"})`, `timestamp(vllm:gpu_prefix_cache_queries_total{job="chat"})`},
		"prefill_queue":  {`timestamp(vllm:num_requests_waiting{role="in"})`},
		"decode_queue":   {`timestamp(vllm:num_requests_waiting{role="out"})`},
	} {
		expr, err := s.expr(query)
		if err != nil {
			t.Fatal(err)
		}
		for _, part := range parts {
			if !strings.Contains(expr, part) {
				t.Errorf("%s lacks %s in %s", query, part, expr)
			}
		}
	}
	for _, query := range []string{"gpu_count", "hourly_cost_usd", "tokens_per_gpu_second"} {
		expr, err := s.expr(query)
		if err != nil {
			t.Fatal(err)
		}
		for _, pool := range []string{"in", "out"} {
			if !strings.Contains(expr, `timestamp(DCGM_FI_DEV_GPU_UTIL{namespace="prod",pod=~"`+pool+`-.*"})`) {
				t.Errorf("%s can use stale %s GPU observations: %s", query, pool, expr)
			}
		}
	}
}
