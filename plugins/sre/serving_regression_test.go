package sre

import (
	"testing"
	"time"

	"go-sre-harness/internal/outcome"
)

func TestSustainedRegressionNeedsTraffic(t *testing.T) {
	now := time.Now()
	var ttft, traffic []outcome.Sample
	for j := 4; j >= 0; j-- {
		at := now.Add(-time.Duration(j) * 15 * time.Second)
		ttft = append(ttft, outcome.Sample{T: at, V: 2})
		traffic = append(traffic, outcome.Sample{T: at, V: 10})
	}
	check := func(want outcome.Verdict) {
		t.Helper()
		if got := regressionVerdict(now, ttft, traffic, 1.5); got != want {
			t.Fatalf("got %s want %s", got, want)
		}
	}
	check(outcome.NotSatisfied)
	traffic[3].V = 0
	check(outcome.Inconclusive)
	traffic[3].V = 10
	ttft[2].V = .7
	check(outcome.Inconclusive)
	for i := range ttft {
		ttft[i].V = .7
	}
	check(outcome.Satisfied)
	ttft = ttft[:2]
	check(outcome.Inconclusive)
}
