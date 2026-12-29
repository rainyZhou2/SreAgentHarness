package verify

import (
	"encoding/json"
	"maps"
	"math"
	"strings"

	"go-sre-harness/internal/domain"
)

type MetricSample struct {
	domain.MetricIdentity
	Value    *float64 `json:"value"`
	Complete bool     `json:"complete"`
}

func ObservationEvidence(o domain.Observation, gc *domain.GoalContext) Evidence {
	e := Evidence{Kind: "observation", OK: o.Outcome == "ok"}
	if !e.OK {
		return e
	}
	var observed, requested struct {
		UID     string `json:"target_uid"`
		Cluster string `json:"cluster"`
		Service string `json:"service"`
	}
	if len(o.Args) > 0 && json.Unmarshal(o.Args, &requested) != nil {
		e.OK = false
		return e
	}
	if gc != nil {
		if uid := gc.Labels["target_uid"]; uid != "" {
			if requested.UID != "" && requested.UID != uid {
				e.Mismatch = true
			}
			requested.UID = uid
			if cluster := gc.Labels["cluster"]; cluster != "" {
				if requested.Cluster != "" && requested.Cluster != cluster {
					e.Mismatch = true
				}
				requested.Cluster = cluster
			}
		}
		if len(gc.Services) == 1 && requested.Service == "" {
			requested.Service = gc.Services[0]
		}
	}
	_ = json.Unmarshal(o.Content, &observed)
	if requested.UID != "" && requested.UID != observed.UID || requested.Cluster != "" && observed.Cluster != "" && requested.Cluster != observed.Cluster ||
		requested.Service != "" && observed.Service != "" && requested.Service != observed.Service {
		e.Mismatch = true
	}
	var sample MetricSample
	if json.Unmarshal(o.Content, &sample) == nil && sample.Metric != "" && o.TrustTag != "T4" && len(o.Injection) == 0 {
		e.Sample = &sample
	}
	return e
}

func metricMatches(m domain.MetricIdentity, s *MetricSample) bool {
	return s != nil && s.Value != nil && s.Complete && !math.IsNaN(*s.Value) && !math.IsInf(*s.Value, 0) &&
		strings.TrimSpace(m.TargetUID) != "" && m.TargetUID == s.TargetUID && strings.TrimSpace(m.Cluster) != "" && m.Cluster == s.Cluster &&
		strings.TrimSpace(m.Metric) != "" && m.Metric == s.Metric && strings.TrimSpace(m.Unit) != "" && m.Unit == s.Unit &&
		strings.TrimSpace(m.Aggregation) != "" && m.Aggregation == s.Aggregation && m.Dimensions != nil && s.Dimensions != nil && maps.Equal(m.Dimensions, s.Dimensions) &&
		!m.Start.IsZero() && m.Start.Before(m.End) && m.Start.Equal(s.Start) && m.End.Equal(s.End)
}

func checkMetric(c Claim, refs []string, ev map[string]Evidence, res ClaimResult) ClaimResult {
	res.Checker = "metric/v1"
	res.Verdict, res.Reason = Insufficient, "need a complete metric sample matching cluster, target UID, dimensions, unit, aggregation and window"
	m := c.Metric
	if m.Threshold == nil || math.IsNaN(*m.Threshold) || math.IsInf(*m.Threshold, 0) {
		return res
	}
	for _, ref := range refs {
		e := ev[ref]
		if !e.OK || e.Mismatch || e.Kind != "observation" || !metricMatches(m.MetricIdentity, e.Sample) {
			continue
		}
		value, threshold := *e.Sample.Value, *m.Threshold
		var match bool
		switch m.Operator {
		case ">":
			match = value > threshold
		case ">=":
			match = value >= threshold
		case "<":
			match = value < threshold
		case "<=":
			match = value <= threshold
		case "==":
			match = value == threshold
		default:
			return res
		}
		if match != (c.Status == "VERIFIED") {
			res.CounterEvidence = append(res.CounterEvidence, ref)
			res.Verdict, res.Reason = Contradicted, "matching metric sample contradicts threshold assertion"
			return res
		}
		res.Evidence = append(res.Evidence, ref)
		res.Verdict, res.Reason = Supported, "complete matching metric sample satisfies threshold assertion"
	}
	return res
}
