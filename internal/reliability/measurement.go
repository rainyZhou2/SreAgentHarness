// Package reliability computes service-level operational and paired policy metrics.
package reliability

import (
	"errors"
	"fmt"
	"regexp"
	"strings"

	"go-sre-harness/internal/cpkit"
)

var (
	ErrInvalid = errors.New("invalid reliability observation")
	identifier = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.:-]{0,127}$`)
)

func ValidID(id string) bool { return identifier.MatchString(id) }

func ValidService(service string) bool {
	ref, err := cpkit.NormalizeRef(service)
	return err == nil && ref == service && cpkit.RefScheme(service) == "service" && !strings.ContainsAny(service, "*%")
}

type Traffic struct {
	Requests int64 `json:"requests"`
	Good     int64 `json:"good_requests"`
}

func (t Traffic) valid() bool {
	return t.Requests >= 0 && t.Requests <= 1e12 && t.Good >= 0 && t.Good <= t.Requests
}

type Review struct {
	Alerts          int64 `json:"alerts"`
	Reviewed        int64 `json:"reviewed"`
	FalsePositives  int64 `json:"false_positives"`
	DuplicateAlerts int64 `json:"duplicate_alerts"`
	Incidents       int64 `json:"incidents"`
	Interventions   int64 `json:"interventions"`
	Repeats         int64 `json:"repeat_incidents"`
}

// Require explicit zeroes. An omitted adverse outcome must never improve a comparison.
func (r *Review) UnmarshalJSON(data []byte) error {
	type counters Review
	x := counters{-1, -1, -1, -1, -1, -1, -1}
	if err := decodeFields(data, &x); err != nil {
		return err
	}
	if !Review(x).consistent() {
		return fmt.Errorf("%w: incomplete or inconsistent review", ErrInvalid)
	}
	*r = Review(x)
	return nil
}

func (r Review) consistent() bool {
	return min(r.Alerts, r.Reviewed, r.FalsePositives, r.DuplicateAlerts, r.Incidents, r.Interventions, r.Repeats) >= 0 &&
		r.FalsePositives <= r.Reviewed && r.Reviewed <= r.Alerts &&
		max(r.Interventions, r.Repeats) <= r.Incidents
}

type Measurement struct {
	Traffic
	ImpactSeconds *int64 `json:"impact_seconds"`
	// ServiceCostMicros accounts for a non-GPU workload on a whole-service basis.
	ServiceCostMicros *int64  `json:"service_cost_usd_micros,omitempty"`
	GPUSeconds        *int64  `json:"gpu_seconds"`
	GPUCostMicros     *int64  `json:"gpu_cost_usd_micros"`
	ReadySeconds      *int64  `json:"ready_seconds"`
	Review            *Review `json:"review"`
}

func (m Measurement) Validate(seconds int64) error {
	if seconds <= 0 || seconds > 86400 || !m.valid() || m.Review != nil && (!m.Review.consistent() || max(m.Review.Alerts, m.Review.DuplicateAlerts, m.Review.Incidents) > 1e9) {
		return ErrInvalid
	}
	for _, v := range []*int64{m.ImpactSeconds, m.ReadySeconds} {
		if v != nil && (*v < 0 || *v > seconds) {
			return fmt.Errorf("%w: duration outside sample", ErrInvalid)
		}
	}
	if m.ServiceCostMicros != nil && (m.GPUSeconds != nil || m.GPUCostMicros != nil) {
		return fmt.Errorf("%w: mixed service and GPU accounting", ErrInvalid)
	}
	for _, v := range []*int64{m.GPUSeconds, m.GPUCostMicros, m.ServiceCostMicros} {
		if v != nil && (*v < 0 || *v > 1e12) {
			return fmt.Errorf("%w: resource usage or cost", ErrInvalid)
		}
	}
	return nil
}

type Metrics struct {
	Traffic
	GoodRate          *float64 `json:"good_rate"`
	ImpactMinutes     *float64 `json:"impact_minutes"`
	ServiceCostMicros *int64   `json:"service_cost_usd_micros,omitempty"`
	GPUMinutes        *float64 `json:"gpu_minutes"`
	GPUCostMicros     *int64   `json:"gpu_cost_usd_micros"`
	USDPerGood        *float64 `json:"usd_per_good_request"`
	WorstReadySeconds *int64   `json:"worst_ready_seconds"`
	Review            *Review  `json:"review"`
	FalsePositiveRate *float64 `json:"false_positive_rate"`
	InterventionRate  *float64 `json:"intervention_rate"`
	RepeatRate        *float64 `json:"repeat_incident_rate"`
}

func ratio(n, d int64) *float64 {
	if d == 0 {
		return nil
	}
	return new(float64(n) / float64(d))
}

// Aggregate uses pooled denominators. Partial coverage invalidates only the affected metric.
func Aggregate(rows []Measurement) Metrics {
	var m Metrics
	if len(rows) == 0 {
		return m
	}
	serviceCost := rows[0].ServiceCostMicros != nil
	var impact, gpu, cost, ready int64
	var reviewed Review
	haveImpact, haveGPU, haveCost, haveReady, haveReview := true, true, true, true, true
	for _, row := range rows {
		m.Good += row.Good
		m.Requests += row.Requests
		if v := row.ImpactSeconds; v == nil {
			haveImpact = false
		} else {
			impact += *v
		}
		if v := row.GPUSeconds; v == nil {
			haveGPU = false
		} else {
			gpu += *v
		}
		v := row.GPUCostMicros
		if serviceCost {
			v = row.ServiceCostMicros
		}
		if v == nil {
			haveCost = false
		} else {
			cost += *v
		}
		if v := row.ReadySeconds; v == nil {
			haveReady = false
		} else {
			ready = max(ready, *v)
		}
		if v := row.Review; v == nil {
			haveReview = false
		} else {
			reviewed.Alerts += v.Alerts
			reviewed.Reviewed += v.Reviewed
			reviewed.FalsePositives += v.FalsePositives
			reviewed.DuplicateAlerts += v.DuplicateAlerts
			reviewed.Incidents += v.Incidents
			reviewed.Interventions += v.Interventions
			reviewed.Repeats += v.Repeats
		}
	}
	m.GoodRate = ratio(m.Good, m.Requests)
	if haveImpact {
		m.ImpactMinutes = ratio(impact, 60)
	}
	if haveGPU {
		m.GPUMinutes = ratio(gpu, 60)
	}
	if haveCost {
		if serviceCost {
			m.ServiceCostMicros = &cost
		} else {
			m.GPUCostMicros = &cost
		}
		if m.Good > 0 {
			m.USDPerGood = new(float64(cost) / 1e6 / float64(m.Good))
		}
	}
	if haveReady {
		m.WorstReadySeconds = &ready
	}
	if haveReview {
		m.Review = &reviewed
		m.FalsePositiveRate = ratio(reviewed.FalsePositives, reviewed.Reviewed)
		m.InterventionRate = ratio(reviewed.Interventions, reviewed.Incidents)
		m.RepeatRate = ratio(reviewed.Repeats, reviewed.Incidents)
	}
	return m
}
