package workclient

import (
	"context"
	"net/http"
	"net/url"
	"time"

	"go-sre-harness/internal/reliability"
)

type (
	ServiceWindow         = reliability.Window
	ServicePeriod         = reliability.Period
	ServiceReport         = reliability.Report
	ServiceTraffic        = reliability.Traffic
	ServiceMeasurement    = reliability.Measurement
	ServiceReview         = reliability.Review
	ServiceCapacity       = reliability.Capacity
	ManualTask            = reliability.Task
	ServiceReleaseTraffic = reliability.ReleaseTraffic
	ServiceRelease        = reliability.Release
)

// RecordServiceWindow returns false without an error on an identical retry.
func (c *Client) RecordServiceWindow(ctx context.Context, w ServiceWindow) (bool, error) {
	var result struct {
		Created bool `json:"created"`
	}
	_, err := c.do(ctx, http.MethodPost, "/api/reliability/windows", nil, w, &result)
	return result.Created, err
}

// ServiceReliability uses the last 168 complete hours by default.
func (c *Client) ServiceReliability(ctx context.Context, p ServicePeriod) (ServiceReport, error) {
	q := url.Values{"service": {p.Service}}
	if !p.From.IsZero() {
		q.Set("from", p.From.UTC().Format(time.RFC3339Nano))
	}
	if !p.Until.IsZero() {
		q.Set("until", p.Until.UTC().Format(time.RFC3339Nano))
	}
	var out ServiceReport
	_, err := c.do(ctx, http.MethodGet, "/api/reliability?"+q.Encode(), nil, nil, &out)
	return out, err
}
