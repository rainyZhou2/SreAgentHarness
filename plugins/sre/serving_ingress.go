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
	at := time.Now()
	check := func(id, sel string, minRPS, minRatio float64) error {
		for _, metric := range []string{ing.TotalMetric, ing.SatisfiedMetric, ing.CanceledMetric} {
			if metric == "" {
				continue
			}
			expr := fmt.Sprintf("min(timestamp(%s{%s}))", metric, sel)
			t, ok, err := p.scalarAt(ctx, expr, at)
			if err != nil || !ok || !(t >= float64(at.Add(-inferenceFreshness).Unix()) && t <= float64(at.Unix()+1)) {
				return capability.NotApplied("missing or stale ingress counters for %s", id)
			}
		}
		rps, ok, err := p.scalarAt(ctx, ing.effectiveExpr(sel), at)
		if err != nil || !ok || !(rps > 0 && rps >= minRPS) {
			return capability.NotApplied("insufficient ingress demand for %s", id)
		}
		ratio, ok, err := p.scalarAt(ctx, ing.ratioExpr(sel, minRPS), at)
		if err != nil || !ok || !(ratio >= 0 && ratio <= 1) {
			return capability.NotApplied("invalid ingress satisfaction for %s", id)
		}
		if scaleIn && ratio < minRatio {
			return capability.NotApplied("cannot scale in during ingress degradation for %s", id)
		}
		return nil
	}
	if err := check("service", ing.Selector, ing.MinEffectiveRPS, ing.MinSatisfiedRatio); err != nil {
		return err
	}
	for _, slice := range ing.Strata {
		if !slice.Optional {
			if err := check(slice.ID, ing.stratumSelector(slice), slice.MinEffectiveRPS, slice.MinSatisfiedRatio); err != nil {
				return err
			}
		}
	}
	return nil
}
