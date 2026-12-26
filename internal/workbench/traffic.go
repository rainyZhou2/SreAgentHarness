package workbench

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/reliability"
)

// TrafficReplay evaluates scale-out policies on a virtual one-second clock.
// The load generator and both controllers are confined to local state.
type TrafficReplay struct {
	RPSPerGPU        int64          `json:"rps_per_gpu"`
	PriceMicros      int64          `json:"usd_micros_per_gpu_second"`
	StressMultiplier int64          `json:"stress_multiplier"`
	Baseline         ScalePolicy    `json:"baseline"`
	Candidate        ScalePolicy    `json:"candidate"`
	Traces           []TrafficTrace `json:"traces"`
}

type ScalePolicy struct {
	Initial   int64 `json:"initial_gpus"`
	Limit     int64 `json:"max_gpus"`
	AtPercent int64 `json:"scale_at_percent"`
	Delay     int   `json:"ready_after_seconds"`
}

func (p ScalePolicy) valid() bool {
	return p.Initial >= 1 && p.Initial <= p.Limit && p.Limit <= 10000 && p.AtPercent >= 1 && p.AtPercent <= 100 && p.Delay >= 1 && p.Delay <= 86400
}

type ArrivalSeries []int64

func (s *ArrivalSeries) UnmarshalJSON(data []byte) error {
	// JSON null otherwise decodes to zero in a slice of integers.
	if bytes.Contains(data, []byte("null")) {
		return invalid("missing arrival sample")
	}
	var values []int64
	if err := json.Unmarshal(data, &values); err != nil {
		return err
	}
	*s = values
	return nil
}

type TrafficTrace struct {
	Stratum string        `json:"stratum"`
	RPS     ArrivalSeries `json:"rps"`
}

func (r *TrafficReplay) run(ctx context.Context, base, candidate string) ([]PolicyPair, error) {
	if !r.Baseline.valid() || !r.Candidate.valid() || r.RPSPerGPU < 1 || r.RPSPerGPU > 1e7 || r.PriceMicros < 1 || r.PriceMicros > 1e6 ||
		r.StressMultiplier < 2 || r.StressMultiplier > 100 || len(r.Traces) < 1 || len(r.Traces) > maxPolicyPairs/2 {
		return nil, invalid("invalid replay bounds, price or policy")
	}
	var pairs []PolicyPair
	points := 0
	for i, trace := range r.Traces {
		points += len(trace.RPS)
		if len(trace.RPS) == 0 || len(trace.RPS) > 86400 || points > 500000 {
			return nil, invalid("expected 1..86400 seconds per trace and at most 500000 seconds in total")
		}
		for _, origin := range []string{historical, isolatedLoad} {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			load := make([]int64, len(trace.RPS))
			for j, q := range trace.RPS {
				if q < 0 || q > 1e8 {
					return nil, invalid("invalid request count in trace %d", i)
				}
				load[j] = q
				if origin == isolatedLoad {
					load[j] *= r.StressMultiplier
				}
			}
			digest, err := cpkit.Hash(load)
			if err != nil {
				return nil, err
			}
			run := func(policy string, p ScalePolicy, arm string) PolicyRun {
				return PolicyRun{ID: fmt.Sprintf("%s-%d-%s", origin, i, arm), Policy: policy, TrafficHash: digest, Measurement: r.simulate(load, p)}
			}
			pairs = append(pairs, PolicyPair{Origin: origin, Stratum: trace.Stratum, Seconds: int64(len(load)), Baseline: run(base, r.Baseline, "baseline"), Candidate: run(candidate, r.Candidate, "candidate")})
		}
	}
	return pairs, nil
}

func (r *TrafficReplay) simulate(load []int64, p ScalePolicy) reliability.Measurement {
	var m reliability.Measurement
	active, allocated := p.Initial, p.Initial
	var impact, gpu, delay int64
	readyAt := 0
	for tick, q := range load {
		if tick == readyAt {
			active = allocated
		}
		capacity := active * r.RPSPerGPU
		m.Requests += q
		m.Good += min(capacity, q)
		if q > capacity {
			impact++
		}
		// A pending allocation is billed but cannot serve. Only one writer can
		// increase the target and it waits for the previous allocation to settle.
		if active == allocated && active < p.Limit && q*100 >= capacity*p.AtPercent {
			perGPU := r.RPSPerGPU * p.AtPercent
			target := max(active+1, (q*100+perGPU-1)/perGPU)
			allocated = min(target, p.Limit)
			readyAt = tick + p.Delay
			delay = int64(p.Delay)
		}
		gpu += allocated
	}
	if active == allocated || readyAt <= len(load) {
		m.ReadySeconds = &delay
	}
	m.ImpactSeconds, m.GPUSeconds, m.GPUCostMicros = &impact, &gpu, new(gpu*r.PriceMicros)
	return m
}
