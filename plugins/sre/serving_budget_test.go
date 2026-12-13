package sre

import (
	"math"
	"testing"
)

func TestServingScaleCostPrecision(t *testing.T) {
	for _, tc := range []struct {
		usd          float64
		price, limit int64
	}{
		{0.29, 290_000, 290_000},
		{0.0000001, 1, 0},
		{1.2345678, 1_234_568, 1_234_567},
	} {
		price, err := usdMicros(tc.usd, true)
		if err != nil || price != tc.price {
			t.Fatalf("price %v: %d %v", tc.usd, price, err)
		}
		limit, err := usdMicros(tc.usd, false)
		if err != nil || limit != tc.limit {
			t.Fatalf("limit %v: %d %v", tc.usd, limit, err)
		}
	}
	for _, invalid := range []float64{-1, math.Inf(1), math.NaN(), math.MaxFloat64} {
		if _, err := usdMicros(invalid, true); err == nil {
			t.Fatalf("accepted invalid cost %v", invalid)
		}
	}
}
