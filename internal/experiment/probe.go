package experiment

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/evidence"
	"go-sre-harness/internal/orchestration"
	"go-sre-harness/internal/outcome"
)

func (o *Observer) get(ctx context.Context, addr, key string, impaired bool) (http.Header, int, []byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, addr, nil)
	if err != nil {
		return nil, 0, nil, err
	}
	req.Header.Set("Cache-Control", "no-store")
	req.Header.Set("Idempotency-Key", key)
	if impaired {
		req.Header.Set("X-Sre-Replay", "1")
	}
	res, err := o.client.Do(req)
	if err != nil {
		return nil, 0, nil, err
	}
	defer res.Body.Close()
	b, err := io.ReadAll(io.LimitReader(res.Body, (64<<10)+1))
	if err != nil || len(b) > 64<<10 || res.StatusCode >= 300 && res.StatusCode < 400 {
		return nil, 0, nil, errInvalid
	}
	return res.Header, res.StatusCode, b, nil
}

// Query a single series at dispatch time, never the post-mitigation current value.
func (o *Observer) observe(ctx context.Context, at time.Time, key string) (orchestration.BreachMeasurement, error) {
	var b orchestration.BreachMeasurement
	q := url.Values{"query": {o.config.Query}, "time": {strconv.FormatInt(at.Unix(), 10)}}
	_, status, raw, err := o.get(ctx, o.config.Metrics+"/api/v1/query?"+q.Encode(), key, false)
	if err != nil {
		return b, err
	}
	var reply struct {
		Status   string
		Warnings []string
		Infos    []string
		Data     struct {
			ResultType string
			Result     []struct {
				Value     []json.RawMessage
				Histogram json.RawMessage
			}
		}
	}
	if status != 200 || domain.CheckDecisionJSON(raw) != nil || json.Unmarshal(raw, &reply) != nil || reply.Status != "success" || len(reply.Warnings)+len(reply.Infos) != 0 || reply.Data.ResultType != "vector" || len(reply.Data.Result) != 1 {
		return b, errInvalid
	}
	row := reply.Data.Result[0]
	var ts float64
	var value string
	if len(row.Histogram) != 0 || len(row.Value) != 2 || json.Unmarshal(row.Value[0], &ts) != nil || ts != float64(at.Unix()) || json.Unmarshal(row.Value[1], &value) != nil {
		return b, errInvalid
	}
	n, err := strconv.ParseFloat(value, 64)
	if err != nil || math.IsNaN(n) || math.IsInf(n, 0) || n < 0 {
		return b, errInvalid
	}
	b.ObservedAt = time.Unix(int64(ts), 0).UTC()
	b.Measure = o.config.Measure
	if b.Measure != "" {
		b.Value = &n
	} else if n <= 1 {
		b.Ratio = n
	} else {
		return b, errInvalid
	}
	return b, nil
}

func (o *Observer) sample(ctx context.Context, index, unit int, measure string, impaired bool, key, version string) (evidence.TrialArm, evidence.RouteWindow, error) {
	c := o.config
	v := c.Variants[index]
	addr := v.URLs[unit]
	if version != "" {
		addr = c.Canary
	}
	a := evidence.TrialArm{Digest: v.Digest, Value: v.Value, Input: cpkit.MustHash([]string{c.Path, c.Expected, strconv.Itoa(c.Samples)})}
	w := evidence.RouteWindow{Start: time.Now().UTC()}
	lat := make([]time.Duration, 0, c.Samples)
	start := time.Now()
	for i := range c.Samples {
		sampleKey := cpkit.MustHash([]string{key, addr, strconv.Itoa(i)})
		before := time.Now()
		h, status, body, err := o.get(ctx, addr+c.Path, sampleKey, impaired)
		lat = append(lat, time.Since(before))
		if err != nil {
			return a, w, err
		}
		if h.Get("X-Sre-Value") != v.Value || len(h.Values("X-Sre-Value")) != 1 {
			return a, w, errInvalid
		}
		if version == "" {
			id := h.Get("X-Sre-Unit")
			if !identifier.MatchString(id) || i > 0 && a.Unit != id || h.Get("X-Sre-Digest") != v.Digest || len(h.Values("X-Sre-Digest")) != 1 || len(h.Values("X-Sre-Unit")) != 1 {
				return a, w, errInvalid
			}
			a.Unit = id
		} else if h.Get("X-Sre-Target-Uid") != c.TargetUID || h.Get("X-Sre-Version") != version || len(h.Values("X-Sre-Target-Uid")) != 1 || len(h.Values("X-Sre-Version")) != 1 {
			return a, w, errInvalid
		}
		a.Samples++
		w.Requests++
		if len(h.Values("X-Sre-Exposed")) > 1 || len(h.Values("X-Sre-Route")) > 1 {
			return a, w, errInvalid
		}
		exposed := h.Get("X-Sre-Exposed")
		switch exposed {
		case "1":
			w.Exposures++
		case "0", "":
		default:
			return a, w, errInvalid
		}
		switch {
		case status != 200 || cpkit.HashBytes(body) != c.Expected:
			a.Failures++
			w.Failures++
		case h.Get("X-Sre-Route") == "primary" && exposed != "1":
			w.PrimaryOK++
		case h.Get("X-Sre-Route") == "fallback" && exposed == "1":
			w.FallbackOK++
		default:
			return a, w, errInvalid
		}
	}
	elapsed := time.Since(start)
	w.End = time.Now().UTC()
	if !w.Valid() || elapsed <= 0 {
		return a, w, errInvalid
	}
	switch measure {
	case outcome.LatencyP95Seconds:
		slices.Sort(lat)
		p := lat[(len(lat)*95+99)/100-1].Seconds()
		a.Measurement = &p
	case outcome.RequestsPerSecond:
		throughput := float64(a.Samples-a.Failures) / elapsed.Seconds()
		a.Measurement = &throughput
	}
	return a, w, nil
}

func (o *Observer) pair(ctx context.Context, candidate, control, unit int, first, impaired bool, measure, key string) (evidence.MatchedTrial, evidence.RouteWindow, error) {
	t := evidence.MatchedTrial{ControlFirst: first, Start: time.Now().UTC()}
	var window evidence.RouteWindow
	order := [2]int{candidate, control}
	if first {
		order[0], order[1] = order[1], order[0]
	}
	for _, i := range order {
		arm, w, err := o.sample(ctx, i, unit, measure, impaired, key, "")
		if err != nil {
			return t, window, fmt.Errorf("sample arm: %w", err)
		}
		if i == candidate {
			t.Candidate, window = arm, w
		} else {
			t.Control = arm
		}
	}
	t.End = time.Now().UTC()
	window.Start, window.End = t.Start, t.End
	if t.Candidate.Unit == t.Control.Unit {
		return t, window, errInvalid
	}
	return t, window, nil
}

func (o *Observer) replay(ctx context.Context, r orchestration.LifecycleRequest, prior json.RawMessage) (orchestration.FailbackSample, error) {
	s := orchestration.FailbackSample{ActionID: r.ActionID, IntentHash: r.IntentHash, Target: r.Target, TargetUID: r.TargetUID, Subject: r.Subject, Version: r.Version, Diff: r.Diff}
	var err error
	if len(prior) > 0 {
		if json.Unmarshal(prior, &s) != nil {
			return s, errInvalid
		}
		if !s.Baseline.PrimaryHealthy() || !s.Replay.Protected() || !s.Return.PrimaryHealthy() {
			return s, nil
		}
	} else {
		_, s.Baseline, err = o.sample(ctx, 2, 0, "", false, r.IdempotencyKey+"/baseline", r.Version)
		if err != nil || !s.Baseline.PrimaryHealthy() {
			return s, errInvalid
		}
		_, s.Replay, err = o.sample(ctx, 2, 0, "", true, r.IdempotencyKey+"/replay", r.Version)
		if err != nil {
			return s, err
		}
	}
	_, s.Return, err = o.sample(ctx, 2, 0, "", false, fmt.Sprintf("%s/return/%d", r.IdempotencyKey, r.Fence), r.Version)
	return s, err
}
