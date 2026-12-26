package sre

import (
	"fmt"
	"math"
	"strings"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/outcome"
)

const ingressFreshness = time.Minute

// Ingress acceptance modes.
const (
	IngressModeShadow  = "shadow"
	IngressModeEnforce = "enforce"
)

// IngressConfig evaluates business recovery from the ingress (gateway or
// independent load-generator) denominator rather than backend-only latency.
//
// Effective ingress requests exclude user-initiated cancellations when
// CanceledMetric is configured; server rejections, timeouts and stream
// abortions remain in the denominator and fail acceptance. Request IDs
// belong in sampled traces and detail logs, never in Prometheus labels.
type IngressConfig struct {
	// Selector matches the ingress counter series (defaults to the
	// service's Selector when empty).
	Selector string `json:"selector,omitempty"`
	// TotalMetric counts deduplicated ingress requests (default
	// "harness_ingress_requests_total").
	TotalMetric string `json:"total_metric,omitempty"`
	// SatisfiedMetric counts deduplicated requests that completed end-to-end
	// without error/stream-break and met applicable latency SLOs (default
	// "harness_ingress_satisfied_requests_total").
	SatisfiedMetric string `json:"satisfied_metric,omitempty"`
	// CanceledMetric optionally counts user-canceled deduplicated requests
	// excluded from the effective denominator.
	CanceledMetric string `json:"canceled_metric,omitempty"`
	// MinSatisfiedRatio is the required satisfied_requests / effective_requests
	// ratio in (0, 1] (default 0.99).
	MinSatisfiedRatio float64 `json:"min_satisfied_ratio,omitempty"`
	// MinEffectiveRPS is the minimum effective request rate below which a
	// ratio sample has insufficient traffic and yields no ratio point
	// (causing INCONCLUSIVE rather than a false pass; default 0.1).
	MinEffectiveRPS float64 `json:"min_effective_rps,omitempty"`
	// Mode is "shadow" (default: evaluate alongside legacy backend-only
	// goal without changing Verdict) or "enforce" (promote ingress
	// acceptance to the authoritative goal and shadow-compare legacy).
	Mode string `json:"mode,omitempty"`
	// Strata adds stratified ratio objectives (by tenant tier, prompt length
	// bucket, model version, source/destination region) that must also hold.
	Strata []IngressStratum `json:"strata,omitempty"`
}

// IngressStratum is one stratified ingress slice (e.g. a destination region
// or tenant tier after traffic shift) evaluated independently so global
// averages cannot hide localized degradation.
type IngressStratum struct {
	ID                string  `json:"id"`
	TargetRef         string  `json:"target_ref,omitempty"`
	Selector          string  `json:"selector"`
	MinSatisfiedRatio float64 `json:"min_satisfied_ratio,omitempty"`
	MinEffectiveRPS   float64 `json:"min_effective_rps,omitempty"`
	Optional          bool    `json:"optional,omitempty"`
}

type stratumKey struct {
	target string
	id     string
}

func (st IngressStratum) target(service string) string {
	if st.TargetRef != "" {
		return st.TargetRef
	}
	return service
}

// The objective's target labels regional evidence. Its query still belongs
// to the service that declared the counters and preflight selector.
func (i *inference) bindStrata(s InferenceService) error {
	if s.Ingress == nil {
		return nil
	}
	for _, st := range s.Ingress.Strata {
		key := stratumKey{target: st.target(s.Ref), id: st.ID}
		if previous, exists := i.strata[key]; exists {
			return fmt.Errorf("ai_infra: ambiguous ingress stratum %s for %s in %s and %s", st.ID, key.target, previous, s.Ref)
		}
		i.strata[key] = s.Ref
	}
	return nil
}

func (c *IngressConfig) clone() *IngressConfig {
	if c == nil {
		return nil
	}
	cp := *c
	if len(c.Strata) > 0 {
		cp.Strata = make([]IngressStratum, len(c.Strata))
		copy(cp.Strata, c.Strata)
	}
	return &cp
}

func (s *InferenceService) validateIngress() error {
	ing := s.Ingress
	if ing == nil {
		return nil
	}
	if ing.Selector == "" {
		ing.Selector = s.Selector
	}
	if !selectorRe.MatchString(ing.Selector) {
		return fmt.Errorf("ingress.selector must be label matchers")
	}
	if ing.TotalMetric == "" {
		ing.TotalMetric = "harness_ingress_requests_total"
	}
	if ing.SatisfiedMetric == "" {
		ing.SatisfiedMetric = "harness_ingress_satisfied_requests_total"
	}
	for name, m := range map[string]string{
		"total_metric":     ing.TotalMetric,
		"satisfied_metric": ing.SatisfiedMetric,
	} {
		if !metricNameRe.MatchString(m) {
			return fmt.Errorf("ingress.%s is not a metric name", name)
		}
	}
	if ing.CanceledMetric != "" && !metricNameRe.MatchString(ing.CanceledMetric) {
		return fmt.Errorf("ingress.canceled_metric is not a metric name")
	}
	if ing.TotalMetric == ing.SatisfiedMetric || ing.CanceledMetric == ing.TotalMetric || ing.CanceledMetric == ing.SatisfiedMetric {
		return fmt.Errorf("ingress counters must use distinct metrics")
	}
	if ing.MinSatisfiedRatio == 0 {
		ing.MinSatisfiedRatio = 0.99
	}
	if !(ing.MinSatisfiedRatio > 0 && ing.MinSatisfiedRatio <= 1) {
		return fmt.Errorf("ingress.min_satisfied_ratio must be within (0, 1]")
	}
	if ing.MinEffectiveRPS == 0 {
		ing.MinEffectiveRPS = 0.1
	}
	if !(ing.MinEffectiveRPS > 0) || math.IsInf(ing.MinEffectiveRPS, 0) {
		return fmt.Errorf("ingress.min_effective_rps must be positive and finite")
	}
	switch ing.Mode {
	case "":
		ing.Mode = IngressModeShadow
	case IngressModeShadow, IngressModeEnforce:
	default:
		return fmt.Errorf("ingress.mode must be %q or %q", IngressModeShadow, IngressModeEnforce)
	}
	if len(ing.Strata) > 16 {
		return fmt.Errorf("ingress.strata exceeds 16 entries")
	}
	seen := map[string]bool{}
	for idx := range ing.Strata {
		st := &ing.Strata[idx]
		st.ID = strings.TrimSpace(st.ID)
		if st.ID == "" || len(st.ID) > 40 || !dns1123.MatchString(strings.ReplaceAll(st.ID, "_", "-")) {
			return fmt.Errorf("ingress.strata[%d].id is invalid", idx)
		}
		if seen[st.ID] {
			return fmt.Errorf("ingress.strata id %q is duplicated", st.ID)
		}
		seen[st.ID] = true
		if !selectorRe.MatchString(st.Selector) {
			return fmt.Errorf("ingress.strata[%s].selector must be label matchers", st.ID)
		}
		if st.TargetRef != "" {
			ref, err := cpkit.NormalizeRef(st.TargetRef)
			if err != nil {
				return fmt.Errorf("ingress.strata[%s].target_ref: %w", st.ID, err)
			}
			st.TargetRef = ref
		}
		if st.MinSatisfiedRatio == 0 {
			st.MinSatisfiedRatio = ing.MinSatisfiedRatio
		}
		if !(st.MinSatisfiedRatio > 0 && st.MinSatisfiedRatio <= 1) {
			return fmt.Errorf("ingress.strata[%s].min_satisfied_ratio must be within (0, 1]", st.ID)
		}
		if st.MinEffectiveRPS == 0 {
			st.MinEffectiveRPS = ing.MinEffectiveRPS
		}
		if !(st.MinEffectiveRPS > 0) || math.IsInf(st.MinEffectiveRPS, 0) {
			return fmt.Errorf("ingress.strata[%s].min_effective_rps must be positive and finite", st.ID)
		}
	}
	return nil
}

func (ing *IngressConfig) effectiveExpr(sel string) string {
	total := fmt.Sprintf("sum(rate(%s{%s}[5m]))", ing.TotalMetric, sel)
	if ing.CanceledMetric == "" {
		return total
	}
	canceled := fmt.Sprintf("sum(rate(%s{%s}[5m]))", ing.CanceledMetric, sel)
	return fmt.Sprintf("clamp_min(%s - %s, 0)", total, canceled)
}

func (ing *IngressConfig) satisfiedExpr(sel string) string {
	return fmt.Sprintf("sum(rate(%s{%s}[5m]))", ing.SatisfiedMetric, sel)
}

func (ing *IngressConfig) ratioExpr(sel string, minRPS float64) string {
	eff := ing.effectiveExpr(sel)
	if minRPS > 0 {
		// Filter out windows below minimum effective demand so Prometheus
		// omits the sample and Outcome marks the window INCONCLUSIVE.
		eff = fmt.Sprintf("(%s >= %g)", eff, minRPS)
	}
	// Mismatched counters must not turn into a perfect recovery sample.
	return fmt.Sprintf("((%s / %s) >= 0) <= 1", ing.satisfiedExpr(sel), eff)
}

func (ing *IngressConfig) stratumSelector(st IngressStratum) string {
	if ing.Selector == "" || st.Selector == ing.Selector || strings.HasPrefix(st.Selector, ing.Selector+",") {
		return st.Selector
	}
	return ing.Selector + "," + st.Selector
}

// Range evaluations timestamp the result at the query step, even when rate
// still uses old counter samples. Filter on the underlying scrape times.
func freshIngress(expr, sel string, metrics ...string) string {
	for _, metric := range metrics {
		if metric != "" {
			expr += fmt.Sprintf(" and (min(timestamp(%s{%s})) >= time() - %d)", metric, sel, ingressFreshness/time.Second)
		}
	}
	return expr
}

func (ing *IngressConfig) freshRatio(sel string, minRPS float64) string {
	return freshIngress(ing.ratioExpr(sel, minRPS), sel, ing.TotalMetric, ing.CanceledMetric, ing.SatisfiedMetric)
}

// exprIngress resolves ingress_* queries on the "inference" metric source.
func (s InferenceService) exprIngress(query string) (string, bool, error) {
	if query != "ingress_satisfied_ratio" && query != "ingress_satisfied_rps" &&
		query != "ingress_effective_rps" && !strings.HasPrefix(query, "ingress_stratum_ratio:") {
		return "", false, nil
	}
	ing := s.Ingress
	if ing == nil {
		return "", true, fmt.Errorf("inference: %s has no ingress acceptance configured", s.Ref)
	}
	sel := ing.Selector
	if sel == "" {
		sel = s.Selector
	}
	switch {
	case query == "ingress_effective_rps":
		return freshIngress(ing.effectiveExpr(sel), sel, ing.TotalMetric, ing.CanceledMetric), true, nil
	case query == "ingress_satisfied_rps":
		return freshIngress(ing.satisfiedExpr(sel), sel, ing.SatisfiedMetric), true, nil
	case query == "ingress_satisfied_ratio":
		return ing.freshRatio(sel, ing.MinEffectiveRPS), true, nil
	case strings.HasPrefix(query, "ingress_stratum_ratio:"):
		id := strings.TrimPrefix(query, "ingress_stratum_ratio:")
		for _, st := range ing.Strata {
			if st.ID == id {
				return ing.freshRatio(ing.stratumSelector(st), st.MinEffectiveRPS), true, nil
			}
		}
		return "", true, fmt.Errorf("inference: %s has no ingress stratum %q", s.Ref, id)
	}
	return "", false, nil
}

// IngressRecoveryGoal builds the ingress-denominator business recovery spec
// for s: backend latency/queue/cost checks plus ingress satisfied request
// ratio, minimum effective demand, and any configured regional/tier strata.
func IngressRecoveryGoal(s InferenceService) (outcome.Spec, error) {
	cp := s.clone()
	if cp.QueueLimit <= 0 {
		cp.QueueLimit = 16
	}
	if err := cp.validateIngress(); err != nil {
		return outcome.Spec{}, err
	}
	if cp.Ingress == nil {
		return outcome.Spec{}, fmt.Errorf("inference: %s has no ingress configuration", s.Ref)
	}
	ing := cp.Ingress
	spec := InferenceSuccess(cp)
	window := spec.StableFor
	if window <= 0 {
		window = cpkit.Duration(10 * time.Minute)
	}
	spec.AllOf = append(spec.AllOf,
		outcome.Objective{ID: "queue", Kind: outcome.KindMetric, TargetRef: cp.Ref, Window: window, MinSamples: 3,
			Metric: &outcome.MetricExpr{Source: "inference", Query: "queue_depth", Aggregate: outcome.AggMax, Operator: "<", Threshold: cp.QueueLimit}},
		outcome.Objective{ID: "ingress_demand", Kind: outcome.KindMetric, TargetRef: cp.Ref, Window: window, MinSamples: 3,
			Metric: &outcome.MetricExpr{Source: "inference", Query: "ingress_effective_rps", Aggregate: outcome.AggMin, Operator: ">=", Threshold: ing.MinEffectiveRPS}},
		outcome.Objective{ID: "ingress_satisfied_ratio", Kind: outcome.KindMetric, TargetRef: cp.Ref, Window: window, MinSamples: 3,
			Metric: &outcome.MetricExpr{Source: "inference", Query: "ingress_satisfied_ratio", Aggregate: outcome.AggMin, Operator: ">=", Threshold: ing.MinSatisfiedRatio}},
	)
	for _, st := range ing.Strata {
		spec.AllOf = append(spec.AllOf, outcome.Objective{
			ID: "stratum_" + st.ID, Kind: outcome.KindMetric, TargetRef: st.target(cp.Ref), Window: window, MinSamples: 3, Optional: st.Optional,
			Metric: &outcome.MetricExpr{Source: "inference", Query: "ingress_stratum_ratio:" + st.ID, Aggregate: outcome.AggMin, Operator: ">=", Threshold: st.MinSatisfiedRatio},
		})
	}
	for j := range spec.AllOf {
		spec.AllOf[j].Freshness = cpkit.Duration(ingressFreshness)
	}
	return spec, nil
}

// recoveryGoals returns the authoritative and optional shadow outcome specs
// for s according to s.Ingress.Mode.
func recoveryGoals(s InferenceService) (outcome.Spec, *outcome.Spec) {
	legacy := recoveryGoal(s)
	if s.Ingress == nil {
		return legacy, nil
	}
	ingress, err := IngressRecoveryGoal(s)
	if err != nil {
		return legacy, nil
	}
	if s.Ingress.Mode == IngressModeEnforce {
		return ingress, &legacy
	}
	return legacy, &ingress
}
