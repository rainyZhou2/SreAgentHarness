package sre

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/mitigation"
	"go-sre-harness/internal/quota"
)

func (i *inference) options(ctx context.Context, s InferenceService, snap snapshot, d Diagnosis) []mitigation.Option {
	options := []mitigation.Option{}
	if i.k == nil || d.Cause == "" || (d.Cause == "prefill_bound" && (snap.TTFTp95 == nil || *snap.TTFTp95 <= s.TTFTSLO)) {
		return options
	}
	ctx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	switch d.Cause {
	case "prefill_saturation":
		if s.Prefill != nil {
			options = append(options, i.scaleOption(ctx, s, s.Prefill, "prefill", snap))
		}
	case "decode_backpressure":
		if s.Decode != nil {
			options = append(options, i.scaleOption(ctx, s, s.Decode, "decode", snap))
		}
	}
	if i.routes != nil {
		for ref, f := range i.routes.cfg.Failover {
			if f.Service == s.Ref {
				options = append(options, i.routes.shiftOption(ctx, ref, f))
			}
		}
	}
	if strings.HasPrefix(s.Ref, "deployment://") {
		opt := mitigation.Option{Action: "deployment.rollback", Target: s.Ref, Preference: 3, Blocked: "verify that the incident followed a deployment"}
		rollback := k8sRollback{&kubernetes{k: i.k}}
		target, err := rollback.resolve(ctx, action.Plan{TargetRef: s.Ref, Args: json.RawMessage(`{}`)})
		dep := target.deployment
		if err != nil || dep.Spec.Paused || dep.Metadata.UID == "" || dep.Metadata.Generation < 1 {
			opt.Blocked = "previous revision unavailable or deployment paused"
		} else {
			opt.Args, _ = json.Marshal(rollbackArgs{ToImage: target.image, Container: target.container})
			for _, c := range dep.Status.Conditions {
				if dep.Status.ObservedGeneration == dep.Metadata.Generation && c.Type == "Progressing" && c.Status == "False" && c.Reason == "ProgressDeadlineExceeded" {
					opt.Blocked = ""
					opt.Preference = 0
				}
			}
		}
		options = append(options, opt)
	}
	mitigation.Rank(options)
	return options
}

func (i *inference) scaleOption(ctx context.Context, s InferenceService, pool *ServingPool, name string, snap snapshot) mitigation.Option {
	opt := mitigation.Option{Action: "serving.scale_" + name, Target: pool.Ref, Preference: 1, Blocked: "pool deployment unavailable"}
	ns, n, err := i.k.nsName(pool.Ref, "deployment")
	if err != nil {
		return opt
	}
	dep, err := i.k.deployment(ctx, ns, n)
	if err != nil {
		return opt
	}
	l := mitigation.Load{Current: int(dep.replicas()), Maximum: pool.MaxReplicas, Step: pool.MaxStep, RPSPerReplica: pool.RPSPerReplica, TokensPerReplica: pool.TokensPerReplica, DrainSeconds: pool.DrainSeconds}
	queue, tokenKey := snap.PrefillQueue, "prompt_tokens_per_s"
	if name == "decode" {
		queue, tokenKey = snap.DecodeQueue, "gen_tokens_per_s"
	} else if snap.TTFTp95 != nil {
		l.TTFT = *snap.TTFTp95
	}
	if queue != nil {
		l.Queue, l.PreviousQueue = *queue, *queue
	}
	now := time.Now()
	read := func(key string, at time.Time) (float64, bool) {
		expr, err := s.expr(key)
		if err != nil {
			return 0, false
		}
		v, ok, err := i.p.scalarAt(ctx, expr, at)
		return v, ok && err == nil && v >= 0
	}
	if pool.RPSPerReplica > 0 {
		rps, ok := read("ttft_request_rate", now)
		if !ok || queue == nil || *queue < 0 {
			opt.Blocked = "missing request rate or pool queue"
			return opt
		}
		l.RPS = rps
		if prev, ok := read(name+"_queue", now.Add(-time.Minute)); ok {
			l.PreviousQueue = prev
		}
	}
	if pool.TokensPerReplica > 0 {
		tokens, ok := read(tokenKey, now)
		if !ok {
			opt.Blocked = "missing token rate"
			return opt
		}
		l.Tokens = tokens
	}
	opt.Forecast = mitigation.Size(l)
	if opt.Replicas <= l.Current || opt.Replicas < pool.MinReplicas {
		opt.Blocked = "outside scale-out bounds"
		return opt
	}
	opt.Args, _ = json.Marshal(map[string]int{"replicas": opt.Replicas})
	a := servingScale{i: i, pool: name}
	pf, err := a.Preflight(ctx, action.Plan{TargetRef: pool.Ref, TargetUID: dep.Metadata.UID, TargetVersion: strconv.FormatInt(dep.Metadata.Generation, 10), Args: opt.Args})
	if err != nil {
		return opt
	}
	opt.Blocked = strings.Join(pf.Reasons, ", ")
	if !pf.Allowed {
		return opt
	}
	for _, q := range pf.Resources {
		if q.Resource == quota.ResourceGPU {
			opt.ExtraGPUs = q.Units
			if s.Cost != nil {
				usd := s.Cost.HourlyUSD(float64(q.Units))
				opt.ExtraUSD = &usd
			}
		}
	}
	if opt.EstimatedTTFT != nil && *opt.EstimatedTTFT > s.TTFTSLO {
		opt.Preference = 3
	}
	return opt
}

func (t *traffic) shiftOption(ctx context.Context, ref string, f FailoverRoute) mitigation.Option {
	opt := mitigation.Option{Action: "traffic.shift", Target: ref, Preference: 2, Blocked: "route unavailable"}
	ns, n, err := t.k.nsName(ref, "virtualservice")
	if err != nil {
		return opt
	}
	vs, err := t.get(ctx, ns, n)
	if err != nil {
		return opt
	}
	routes, _ := vs.httpRoutes()
	cur, err := f.current(vs, routeIndex(routes, f.Route))
	if err != nil || cur >= 100 {
		opt.Blocked = "route changed or already shifted"
		return opt
	}
	next := min(100, cur+f.Step)
	opt.Args, _ = json.Marshal(shiftArgs{Route: f.Route, Weights: map[string]int{f.To: next, f.From: 100 - next}})
	pf, err := (&trafficShift{t}).Preflight(ctx, action.Plan{TargetRef: ref, TargetUID: vs.meta.UID, TargetVersion: strconv.FormatInt(vs.meta.Generation, 10), Args: opt.Args})
	if err != nil {
		return opt
	}
	if !pf.Allowed {
		opt.Blocked = strings.Join(pf.Reasons, ", ")
		return opt
	}
	opt.Blocked = ""
	opt.ShiftRPS = pf.Resources[0].Units
	return opt
}
