package gateway

import (
	"math"
	"testing"
)

func TestProviderWindowBoundaries(t *testing.T) {
	limit := ProviderLimit{Requests: 8, Tokens: 700, ReservedRequests: 2, ReservedTokens: 200}
	window := ProviderUsage{Requests: 4, Tokens: 500, NormalRequests: 3, NormalTokens: 300}
	if !limit.Allows(window, 200, false) || limit.Allows(window, 201, true) || limit.Allows(window, 0, true) {
		t.Fatal("unbounded or over total capacity")
	}
	window.NormalTokens = 450
	if limit.Allows(window, 51, false) || !limit.Allows(window, 51, true) {
		t.Fatal("emergency capacity")
	}
	window.Tokens = math.MaxInt64
	if limit.Allows(window, 500, true) {
		t.Fatal("overflow")
	}
}
