package sre

import (
	"context"
	"fmt"
	"time"

	"go-sre-harness/internal/mitigation"
)

type servingAssessment struct {
	Engine           string                         `json:"engine"`
	Service          string                         `json:"service"`
	Observed         time.Time                      `json:"observed_at"`
	Metrics          snapshot                       `json:"metrics"`
	WithinLatencySLO bool                           `json:"within_latency_slo"`
	Forecasts        map[string]mitigation.Forecast `json:"pool_forecasts"`
}

func (i *inference) assessServing(ctx context.Context, s InferenceService) (servingAssessment, error) {
	a := servingAssessment{Engine: s.Engine, Service: s.Ref, Observed: time.Now().UTC(), Forecasts: map[string]mitigation.Forecast{}}
	snap, err := i.snapshot(ctx, s)
	if err != nil || snap.TTFTp95 == nil || *snap.TTFTp95 <= 0 || snap.GenTokens == nil || *snap.GenTokens <= 0 {
		return a, fmt.Errorf("active latency and token observations required")
	}
	a.Metrics = snap
	a.WithinLatencySLO = *snap.TTFTp95 <= s.TTFTSLO
	if s.TPOTSLO > 0 {
		if snap.TPOTp95 == nil || *snap.TPOTp95 <= 0 {
			return a, fmt.Errorf("TPOT metric required")
		}
		a.WithinLatencySLO = a.WithinLatencySLO && *snap.TPOTp95 <= s.TPOTSLO
	}
	if s.E2ESLO > 0 {
		if snap.E2Ep95 == nil || *snap.E2Ep95 <= 0 {
			return a, fmt.Errorf("end-to-end latency metric required")
		}
		a.WithinLatencySLO = a.WithinLatencySLO && *snap.E2Ep95 <= s.E2ESLO
	}
	for _, name := range []string{"prefill", "decode"} {
		pool, q := s.Prefill, snap.PrefillQueue
		if name == "decode" {
			pool, q = s.Decode, snap.DecodeQueue
		}
		if pool == nil {
			continue
		}
		if q == nil || *q < 0 {
			return a, fmt.Errorf("%s queue unavailable", name)
		}
		opt := i.scaleOption(ctx, s, pool, name, snap)
		if opt.Blocked != "" || opt.ExtraGPUs <= 0 {
			return a, fmt.Errorf("%s scale-out preflight refused: %s", name, opt.Blocked)
		}
		a.Forecasts[name] = opt.Forecast
	}
	if len(a.Forecasts) == 0 {
		return a, fmt.Errorf("configure at least one serving pool")
	}
	return a, nil
}
