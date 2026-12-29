package sre

import (
	"context"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"time"

	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/outcome"
)

// ServingPool is one pool of a prefill/decode-separated deployment.
type ServingPool struct {
	RPSPerReplica    float64             `json:"rps_per_replica,omitempty"`
	TokensPerReplica float64             `json:"tokens_per_second_per_replica,omitempty"`
	DrainSeconds     float64             `json:"drain_seconds,omitempty"`
	RollbackTTFT     float64             `json:"rollback_ttft_seconds,omitempty"`
	Cooldown         capability.Duration `json:"cooldown,omitempty"`
	MaxPendingGPUs   int64               `json:"max_pending_gpus,omitempty"`
	// Ref is the pool's Deployment (deployment://<ns>/<name>).
	Ref string `json:"ref"`
	// Selector is the PromQL label matcher of the pool's series.
	Selector string `json:"selector"`
	// QueueLimit marks the pool as backed up (default: the service's).
	QueueLimit float64 `json:"queue_limit,omitempty"`
	// MinReplicas and MaxReplicas bound scaling; MaxStep bounds one action
	// (default 2 replicas).
	MinReplicas    int `json:"min_replicas,omitempty"`
	MaxReplicas    int `json:"max_replicas"`
	MaxStep        int `json:"max_step,omitempty"`
	GPUsPerReplica int `json:"gpus_per_replica,omitempty"`
}

// CostModel prices serving capacity (design §14.6): cost is minimized
// inside the reliability constraints, never traded against them.
type CostModel struct {
	GPUHourUSD float64 `json:"gpu_hour_usd"`
	// MaxHourlyUSD is the budget a scale-out may not exceed (0: no cap).
	MaxHourlyUSD float64 `json:"max_hourly_usd,omitempty"`
}

// HourlyUSD is the cost of running gpus for one hour.
func (c *CostModel) HourlyUSD(gpus float64) float64 {
	if c == nil {
		return 0
	}
	return gpus * c.GPUHourUSD
}

// Inference metric keys and their default series per engine. Engines rename
// metrics between versions: the service's "metrics" map overrides any key.
var engineExtra = map[string]map[string]string{
	"vllm": {"tpot": "vllm:time_per_output_token_seconds_bucket", "e2e": "vllm:e2e_request_latency_seconds_bucket",
		"prompt": "vllm:prompt_tokens_total", "cache_hits": "vllm:gpu_prefix_cache_hits_total",
		"cache_queries": "vllm:gpu_prefix_cache_queries_total"},
	"sglang": {"itl": "sglang:inter_token_latency_seconds_bucket", "tpot": "sglang:time_per_output_token_seconds_bucket", "e2e": "sglang:e2e_request_latency_seconds_bucket",
		"prompt": "sglang:prompt_tokens_total", "cache_hit_rate": "sglang:cache_hit_rate"},
}

var metricNameRe = regexp.MustCompile(`^[a-zA-Z_:][a-zA-Z0-9_:]{0,199}$`)

func (s InferenceService) metric(key string) string {
	if v := s.Metrics[key]; v != "" {
		return v
	}
	switch m := engines[s.Engine]; key {
	case "ttft":
		return m.ttft
	case "gen":
		return m.gen
	case "kv":
		return m.kv
	case "queue":
		return m.queue
	case "running":
		return m.running
	}
	return engineExtra[s.Engine][key]
}

func (s InferenceService) clone() InferenceService {
	s.Metrics = maps.Clone(s.Metrics)
	s.DiagnosticSignals = slices.Clone(s.DiagnosticSignals)
	if s.Prefill != nil {
		p := *s.Prefill
		s.Prefill = &p
	}
	if s.Decode != nil {
		p := *s.Decode
		s.Decode = &p
	}
	if s.Cost != nil {
		c := *s.Cost
		s.Cost = &c
	}
	if s.ParallelIncident != nil {
		b := *s.ParallelIncident
		s.ParallelIncident = &b
	}
	s.Ingress = s.Ingress.clone()
	return s
}

func (s InferenceService) validateDiagnosis() error {
	if err := validateSignals(s.DiagnosticSignals); err != nil {
		return err
	}
	for k, v := range s.Metrics {
		if !metricNameRe.MatchString(v) {
			return fmt.Errorf("metrics.%s is not a metric name", k)
		}
	}
	if s.TPOTSLO < 0 || s.E2ESLO < 0 || s.StreamBreakSLO < 0 || s.StreamBreakSLO >= 1 || s.GPUsPerReplica < 0 {
		return fmt.Errorf("SLOs and gpus_per_replica must not be negative (stream_break_slo_ratio in [0, 1))")
	}
	if s.StreamBreakSLO > 0 && s.Metrics["stream_breaks"] == "" {
		return fmt.Errorf("stream_break_slo_ratio requires metrics.stream_breaks")
	}
	for name, p := range map[string]*ServingPool{"prefill": s.Prefill, "decode": s.Decode} {
		if p == nil {
			continue
		}
		ref, err := cpkit.NormalizeRef(p.Ref)
		if err != nil || cpkit.RefScheme(ref) != "deployment" {
			return fmt.Errorf("%s.ref must be a deployment:// ref", name)
		}
		p.Ref = ref
		if !selectorRe.MatchString(p.Selector) {
			return fmt.Errorf("%s.selector must be label matchers", name)
		}
		if p.RollbackTTFT != 0 && p.RollbackTTFT <= s.TTFTSLO {
			return fmt.Errorf("%s rollback_ttft_seconds must exceed the TTFT SLO", name)
		}
		if p.RPSPerReplica < 0 || p.TokensPerReplica < 0 || p.DrainSeconds < 0 || p.QueueLimit < 0 {
			return fmt.Errorf("%s: capacity and queue parameters cannot be negative", name)
		}
		if p.Cooldown < 0 || p.MaxPendingGPUs < 0 || p.MaxReplicas < 1 || p.MinReplicas < 0 || p.MinReplicas > p.MaxReplicas || p.MaxStep < 0 || p.GPUsPerReplica < 0 {
			return fmt.Errorf("%s: need 0 <= min_replicas <= max_replicas and max_replicas >= 1", name)
		}
		if p.MinReplicas == 0 {
			p.MinReplicas = 1
		}
		if p.MaxStep == 0 {
			p.MaxStep = 2
		}
	}
	if c := s.Cost; c != nil && (c.GPUHourUSD <= 0 || c.MaxHourlyUSD < 0) {
		return fmt.Errorf("cost.gpu_hour_usd must be positive")
	}
	return nil
}

func (s InferenceService) gpuCountExpr() (string, error) {
	var refs []string
	for _, pool := range []*ServingPool{s.Prefill, s.Decode} {
		if pool != nil {
			refs = append(refs, pool.Ref)
		}
	}
	if len(refs) == 0 {
		refs = []string{s.Ref}
	}
	var series []string
	for _, ref := range refs {
		_, path, _ := strings.Cut(ref, "://")
		ns, name, ok := strings.Cut(path, "/")
		if !ok || !dns1123.MatchString(ns) || !dns1123.MatchString(name) {
			return "", fmt.Errorf("inference: %s has no valid namespace/name for GPU accounting", ref)
		}
		series = append(series, `DCGM_FI_DEV_GPU_UTIL{namespace="`+ns+`",pod=~"`+labelValue(regexp.QuoteMeta(name))+`-.*"}`)
	}
	expr := "count(" + strings.Join(series, " or ") + ")"
	for _, pool := range series {
		expr = freshSeries(expr, pool)
	}
	return expr, nil
}

// exprDiagnosis renders the inference diagnosis queries; ok is false for a query it does not own.
func (s InferenceService) exprDiagnosis(query string) (string, bool, error) {
	sel := s.Selector
	need := func(key string) (string, error) {
		m := s.metric(key)
		if m == "" {
			return "", fmt.Errorf("inference: engine %s has no default series for %q; set metrics.%s", s.Engine, key, key)
		}
		return m, nil
	}
	quantile := func(key string) (string, bool, error) {
		m, err := need(key)
		if err != nil {
			return "", true, err
		}
		return inferenceQuantile("0.95", m, sel), true, nil
	}
	pool := func(p *ServingPool, name string) (string, bool, error) {
		if p == nil {
			return "", true, fmt.Errorf("inference: %s has no %s pool configured", s.Ref, name)
		}
		m, err := need("queue")
		if err != nil {
			return "", true, err
		}
		return inferenceGauge("sum", m, p.Selector), true, nil
	}
	switch query {
	case "itl_p95":
		return quantile("itl")
	case "tpot_p95":
		return quantile("tpot")
	case "e2e_p95":
		return quantile("e2e")
	case "prompt_tokens_per_s":
		m, err := need("prompt")
		if err != nil {
			return "", true, err
		}
		return inferenceSumRate(m, sel), true, nil
	case "cache_hit_rate":
		if m := s.metric("cache_hit_rate"); m != "" {
			return inferenceGauge("avg", m, sel), true, nil
		}
		hits, err := need("cache_hits")
		if err != nil {
			return "", true, err
		}
		queries, err := need("cache_queries")
		if err != nil {
			return "", true, err
		}
		expr := fmt.Sprintf("sum(%s) / sum(%s)", inferenceRate(hits, sel), inferenceRate(queries, sel))
		return freshInference(expr, sel, hits, queries), true, nil
	case "prefill_queue":
		return pool(s.Prefill, "prefill")
	case "decode_queue":
		return pool(s.Decode, "decode")
	case "gpu_count":
		e, err := s.gpuCountExpr()
		return e, true, err
	case "tokens_per_gpu_second":
		g, err := s.gpuCountExpr()
		if err != nil {
			return "", true, err
		}
		gen := s.metric("gen")
		expr := fmt.Sprintf("sum(%s) / (%s)", inferenceRate(gen, sel), g)
		return freshInference(expr, sel, gen), true, nil
	case "hourly_cost_usd":
		if s.Cost == nil {
			return "", true, fmt.Errorf("inference: %s has no cost model", s.Ref)
		}
		g, err := s.gpuCountExpr()
		return fmt.Sprintf("(%s) * %g", g, s.Cost.GPUHourUSD), true, err
	case "stream_break_rate":
		m, err := need("stream_breaks")
		if err != nil {
			return "", true, err
		}
		return inferenceSumRate(m, sel), true, nil
	case "stream_break_ratio":
		m, err := need("stream_breaks")
		if err != nil {
			return "", true, err
		}
		count := s.ttftCount()
		expr := fmt.Sprintf("clamp_max(sum(%s) / (sum(%s) > 0), 1)", inferenceRate(m, sel), inferenceRate(count, sel))
		return freshInference(expr, sel, m, count), true, nil
	}
	return "", false, nil
}

// snapshotDiagnosis reads the optional signals. A signal that cannot be read is
// left out: the diagnosis then says less, it does not guess.
func (i *inference) snapshotDiagnosis(ctx context.Context, s InferenceService, snap *snapshot, at time.Time) {
	read := func(query string, dst **float64) {
		expr, err := s.expr(query)
		if err != nil {
			return
		}
		if v, ok, err := i.p.scalarAt(ctx, expr, at); err == nil && ok {
			*dst = &v
		}
	}
	if s.TPOTSLO > 0 || s.Metrics["tpot"] != "" {
		read("tpot_p95", &snap.TPOTp95)
	}
	if s.E2ESLO > 0 || s.Metrics["e2e"] != "" {
		read("e2e_p95", &snap.E2Ep95)
	}
	if s.Prefill != nil {
		read("prefill_queue", &snap.PrefillQueue)
	}
	if s.Decode != nil {
		read("decode_queue", &snap.DecodeQueue)
	}
	if s.metric("cache_hit_rate") != "" || s.metric("cache_hits") != "" && s.Metrics["cache_hits"] != "" {
		read("cache_hit_rate", &snap.CacheHitRate)
	}
	if s.StreamBreakSLO > 0 || s.Metrics["stream_breaks"] != "" {
		read("stream_break_ratio", &snap.StreamBreakRatio)
	}
	// Inter-token gaps are token-weighted, unlike per-request TPOT.
	if s.metric("itl") != "" {
		read("itl_p95", &snap.ITLp95)
	}
}

func (s InferenceService) poolQueueLimit(p *ServingPool) float64 {
	if p != nil && p.QueueLimit > 0 {
		return p.QueueLimit
	}
	return s.QueueLimit
}

// diagnosePD tells where a prefill/decode-separated service is short
// (design §14.4): TTFT is governed by the prefill path, TPOT by decode.
//   - decode_backpressure: a confirmed decode backlog. TPOT alone can
//     also reflect slow collectives or I/O, so it cannot justify scale-out.
//   - prefill_saturation: the prefill pool is backed up while TPOT holds —
//     requests wait before their first token.
//
// ok is false when the signals do not decide; the caller falls back to
// the single-pool classification.
func diagnosePD(s InferenceService, snap snapshot) (Diagnosis, bool) {
	var d Diagnosis
	limit := s.poolQueueLimit
	tpotBreach := s.TPOTSLO > 0 && snap.TPOTp95 != nil && *snap.TPOTp95 > s.TPOTSLO
	decodeBacked := snap.DecodeQueue != nil && *snap.DecodeQueue >= limit(s.Decode)
	prefillBacked := snap.PrefillQueue != nil && *snap.PrefillQueue >= limit(s.Prefill)
	if snap.TPOTp95 != nil && s.TPOTSLO > 0 {
		d.Evidence = append(d.Evidence, fmt.Sprintf("TPOT p95 %.3fs (SLO %.3fs)", *snap.TPOTp95, s.TPOTSLO))
	}
	if snap.PrefillQueue != nil {
		d.Evidence = append(d.Evidence, fmt.Sprintf("prefill queue %.0f (limit %.0f)", *snap.PrefillQueue, limit(s.Prefill)))
	}
	if snap.DecodeQueue != nil {
		d.Evidence = append(d.Evidence, fmt.Sprintf("decode queue %.0f (limit %.0f)", *snap.DecodeQueue, limit(s.Decode)))
	}
	if snap.CacheHitRate != nil {
		d.Evidence = append(d.Evidence, fmt.Sprintf("prefix cache hit rate %.0f%%", *snap.CacheHitRate*100))
	}
	switch {
	case tpotBreach && !decodeBacked:
		d.Cause = "decode_latency"
		d.Suggested = "check decode capacity, NCCL collective stalls and worker I/O before attributing a TPOT breach to backlog"
	case decodeBacked:
		d.Cause = "decode_backpressure"
		d.Suggested = "deployment.scale (add replicas)"
		if s.Decode != nil {
			d.Suggested = "serving.scale_decode on " + s.Decode.Ref
		}
	case prefillBacked:
		d.Cause = "prefill_saturation"
		d.Suggested = "serving.scale_prefill on " + s.Prefill.Ref
	default:
		return Diagnosis{}, false
	}
	return d, true
}

// InferenceSuccess is the success spec of an inference Work under several
// objectives (design §14.5): TTFT and, when configured, TPOT and end-to-end
// latency within their SLOs over a stable window, and the hourly cost
// inside the budget. Higher GPU utilization alone is never success.
func InferenceSuccess(s InferenceService) outcome.Spec {
	window := cpkit.Duration(10 * time.Minute)
	metric := func(id, query, op string, threshold float64, optional bool) outcome.Objective {
		return outcome.Objective{ID: id, Kind: outcome.KindMetric, TargetRef: s.Ref, Window: window, MinSamples: 3, Optional: optional,
			Metric: &outcome.MetricExpr{Source: "inference", Query: query, Aggregate: outcome.AggMax, Operator: op, Threshold: threshold}}
	}
	spec := outcome.Spec{Version: 1, StableFor: window, AllOf: []outcome.Objective{metric("ttft", "ttft_p95", "<", s.TTFTSLO, false)}}
	if s.TPOTSLO > 0 {
		spec.AllOf = append(spec.AllOf, metric("tpot", "tpot_p95", "<", s.TPOTSLO, false))
	}
	if s.E2ESLO > 0 {
		spec.AllOf = append(spec.AllOf, metric("e2e", "e2e_p95", "<", s.E2ESLO, false))
	}
	if s.StreamBreakSLO > 0 {
		spec.AllOf = append(spec.AllOf, metric("stream_breaks", "stream_break_ratio", "<=", s.StreamBreakSLO, false))
	}
	if s.Cost != nil && s.Cost.MaxHourlyUSD > 0 {
		spec.AllOf = append(spec.AllOf, metric("cost", "hourly_cost_usd", "<=", s.Cost.MaxHourlyUSD, false))
	}
	return spec
}
