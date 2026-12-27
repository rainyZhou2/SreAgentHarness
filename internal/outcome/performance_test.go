package outcome

import (
	"math"
	"testing"
)

func TestPerformanceGate(t *testing.T) {
	for _, tc := range []struct {
		measure, op        string
		candidate, control float64
	}{
		{LatencyP95Seconds, OpLTE, 2, 1}, {LatencyP95Seconds, OpLT, 1, .5},
		{RequestsPerSecond, OpGT, 1, 2}, {RequestsPerSecond, OpGTE, .5, 1},
	} {
		p := Performance{Measure: tc.measure, Operator: tc.op, Threshold: 1, Observed: tc.candidate}
		if !p.Reproduced(&tc.candidate, &tc.control) || p.Reproduced(&tc.control, &tc.candidate) {
			t.Fatal(tc)
		}
		for _, bad := range []float64{math.NaN(), math.Inf(1), -1, tc.control} {
			p.Observed = bad
			if p.Breached() {
				t.Fatal(tc, bad)
			}
		}
		p.Observed = 0
		if p.Breached() != (tc.measure == RequestsPerSecond) {
			t.Fatal(tc)
		}
		p.Operator = OpEQ
		if p.Valid() {
			t.Fatal("unsupported comparison")
		}
	}
}
