package outcome

import "math"

const (
	LatencyP95Seconds = "latency_p95_seconds"
	RequestsPerSecond = "requests_per_second"
)

// Performance pins a historical breach to the same comparison used for live acceptance.
type Performance struct {
	Measure   string  `json:"measure"`
	Operator  string  `json:"operator"`
	Threshold float64 `json:"threshold"`
	Observed  float64 `json:"observed"`
}

func (p Performance) Valid() bool {
	if !(p.Threshold > 0) || math.IsInf(p.Threshold, 0) {
		return false
	}
	switch p.Measure {
	case LatencyP95Seconds:
		return p.Operator == OpLT || p.Operator == OpLTE
	case RequestsPerSecond:
		return p.Operator == OpGT || p.Operator == OpGTE
	default:
		return false
	}
}

func (p Performance) Breached() bool {
	return p.Valid() && p.Observed >= 0 && !math.IsInf(p.Observed, 0) && !compare(p.Operator, p.Observed, p.Threshold)
}

func (p Performance) Reproduced(candidate, control *float64) bool {
	return p.Breached() && candidate != nil && control != nil && *candidate > 0 && *control > 0 &&
		!math.IsInf(*candidate, 0) && !math.IsInf(*control, 0) &&
		!compare(p.Operator, *candidate, p.Threshold) && compare(p.Operator, *control, p.Threshold)
}
