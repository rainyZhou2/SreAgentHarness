package sre

import (
	"context"
	"encoding/json"
	"math"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/outcome"
)

func (a *servingScale) baseline(ctx context.Context, sp scalePlan) (float64, error) {
	if sp.pool.RollbackTTFT == 0 {
		return 0, nil
	}
	expr, err := sp.svc.expr("ttft_p95")
	if err != nil {
		return 0, err
	}
	v, ok, err := a.i.p.scalar(ctx, expr)
	if err != nil || !ok || v <= 0 {
		return 0, capability.NotApplied("TTFT baseline unavailable")
	}
	return v, nil
}

func (a *servingScale) AssessChange(ctx context.Context, r action.Record, now time.Time) (outcome.Verdict, string) {
	svc, ok := a.i.byRef[a.i.pools[r.TargetRef]]
	pool := svc.Prefill
	if a.pool == "decode" {
		pool = svc.Decode
	}
	if !ok || pool == nil {
		return outcome.Inconclusive, "missing pool configuration"
	}
	if pool.RollbackTTFT == 0 {
		return outcome.Satisfied, ""
	}
	var e scaleEvidence
	if r.Inspect == nil || json.Unmarshal(r.Inspect.Detail, &e) != nil || e.Receipt.Baseline <= 0 || e.Receipt.EffectKey != r.EffectKey {
		return outcome.Inconclusive, "missing original TTFT baseline"
	}
	// The histogram rate spans five minutes. Exclude every pre-convergence sample.
	if r.ReadySince == nil || now.Sub(*r.ReadySince) < 6*time.Minute {
		return outcome.Inconclusive, "waiting for post-rollout observations"
	}
	read := func(name string) ([]outcome.Sample, error) {
		v, err := a.i.QueryRange(ctx, outcome.MetricQuery{TenantID: r.TenantID, TargetRef: svc.Ref, Query: name, Start: now.Add(-time.Minute), End: now})
		return v.Samples, err
	}
	latency, err := read("ttft_p95")
	if err != nil {
		return outcome.Inconclusive, "TTFT observation unavailable"
	}
	traffic, err := read("ttft_request_rate")
	if err != nil {
		return outcome.Inconclusive, "traffic observation unavailable"
	}
	switch regressionVerdict(now, latency, traffic, max(pool.RollbackTTFT, e.Receipt.Baseline)) {
	case outcome.NotSatisfied:
		return outcome.NotSatisfied, "sustained TTFT regression above baseline and configured rollback threshold"
	case outcome.Satisfied:
		return outcome.Satisfied, "no sustained TTFT regression"
	default:
		return outcome.Inconclusive, "insufficient consistent TTFT and traffic observations"
	}
}

func regressionVerdict(now time.Time, latency, traffic []outcome.Sample, threshold float64) outcome.Verdict {
	if len(latency) < 3 || len(latency) != len(traffic) {
		return outcome.Inconclusive
	}
	above := 0
	for j, s := range latency {
		tr := traffic[j]
		if !s.T.Equal(tr.T) || s.T.After(now) || now.Sub(s.T) > 61*time.Second || s.V <= 0 || tr.V <= 0 || math.IsNaN(s.V) || math.IsInf(s.V, 0) || math.IsNaN(tr.V) || math.IsInf(tr.V, 0) {
			return outcome.Inconclusive
		}
		if j > 0 && (!s.T.After(latency[j-1].T) || s.T.Sub(latency[j-1].T) > 25*time.Second) {
			return outcome.Inconclusive
		}
		if s.V > threshold {
			above++
		}
	}
	if now.Sub(latency[0].T) < 45*time.Second || now.Sub(latency[len(latency)-1].T) > 20*time.Second {
		return outcome.Inconclusive
	}
	if above == len(latency) {
		return outcome.NotSatisfied
	}
	if above == 0 {
		return outcome.Satisfied
	}
	return outcome.Inconclusive
}
