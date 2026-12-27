package evidence

import "time"

// Each eligible request has one terminal outcome. Exposure counts primary
// failures, including those masked by a successful fallback.
type RouteWindow struct {
	Start, End                                           time.Time
	Requests, PrimaryOK, FallbackOK, Failures, Exposures int
}

func (p RouteWindow) Valid() bool {
	return !p.Start.IsZero() && p.Start.Before(p.End) && p.End.Sub(p.Start) <= 2*time.Minute && p.Requests >= minTrialSamples && p.Requests <= maxTrialSamples &&
		p.PrimaryOK >= 0 && p.PrimaryOK <= p.Requests && p.FallbackOK >= 0 && p.FallbackOK <= p.Requests &&
		p.Failures >= 0 && p.Failures <= p.Requests && p.Exposures >= 0 && p.Exposures <= p.Requests &&
		p.PrimaryOK+p.FallbackOK+p.Failures == p.Requests
}

func (p RouteWindow) PrimaryHealthy() bool {
	return p.Valid() && p.PrimaryOK == p.Requests && p.Exposures == 0
}

func (p RouteWindow) Protected() bool {
	return p.Valid() && p.Exposures >= minTrialSamples && p.FallbackOK == p.Exposures && p.Failures == 0
}
