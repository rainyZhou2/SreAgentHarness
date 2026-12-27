package sre

import (
	"context"
	"fmt"
	"time"

	"go-sre-harness/internal/capability"
)

// Preflight and dispatch use the same instant for every required slice within
// one check. An aggregate alone can mask missing or unhealthy regions.
func (p promAPI) checkIngress(ctx context.Context, ing *IngressConfig, scaleIn bool) error {
	if ing == nil || ing.Mode != IngressModeEnforce {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	at := time.Now().UTC().Truncate(time.Second)
	var totalSatisfied, totalFailed float64
	check := func(id, sel string, minRPS, minRatio float64, aggregate bool) error {
		for _, metric := range []string{ing.TotalMetric, ing.SatisfiedMetric, ing.CanceledMetric} {
			if metric == "" {
				continue
			}
			expr := fmt.Sprintf("min(timestamp(%[1]s{%[2]s})) and (max(timestamp(%[1]s{%[2]s})) <= time())", metric, sel)
			t, err := p.checkedScalar(ctx, expr, at)
			if err != nil || t < float64(at.Add(-inferenceFreshness).Unix()) || t > float64(at.Unix()) {
				return capability.NotApplied("missing or stale ingress counters for %s", id)
			}
		}
		rps, err := p.checkedScalar(ctx, ing.effectiveExpr(sel), at)
		if err != nil || !(rps > 0 && rps >= minRPS) {
			return capability.NotApplied("insufficient ingress demand for %s", id)
		}
		ratio, err := p.checkedScalar(ctx, ing.ratioExpr(sel, minRPS), at)
		if err != nil || !(ratio >= 0 && ratio <= 1) {
			return capability.NotApplied("invalid ingress satisfaction for %s", id)
		}
		satisfied, failed := rps*ratio, rps*(1-ratio)
		if aggregate {
			totalSatisfied, totalFailed = satisfied, failed
		} else if satisfied > totalSatisfied+1e-9 || failed > totalFailed+1e-9 {
			return capability.NotApplied("ingress stratum %s conflicts with service counters", id)
		}
		if scaleIn && ratio < minRatio {
			return capability.NotApplied("cannot scale in during ingress degradation for %s", id)
		}
		return nil
	}
	if err := check("service", ing.Selector, ing.MinEffectiveRPS, ing.MinSatisfiedRatio, true); err != nil {
		return err
	}
	for _, slice := range ing.Strata {
		if !slice.Optional {
			if err := check(slice.ID, ing.stratumSelector(slice), slice.MinEffectiveRPS, slice.MinSatisfiedRatio, false); err != nil {
				return err
			}
		}
	}
	return nil
}
