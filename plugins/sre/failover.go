package sre

import (
	"context"
	"fmt"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/quota"
)

const shiftTime = "sre-harness.io/shift-time"

type FailoverRoute struct {
	Service       string `json:"service"`
	Route         string `json:"route"`
	From          string `json:"from"`
	To            string `json:"to"`
	Cluster       string `json:"cluster"`
	RemoteService string `json:"remote_service"`
	PeakRPS       int64  `json:"peak_rps"`
	Step          int    `json:"step"`
}

func (t *traffic) bindFailover(i *inference) error {
	if i == nil {
		return fmt.Errorf("traffic.failover requires ai_infra.inference")
	}
	for ref, f := range t.cfg.Failover {
		if _, _, err := t.k.nsName(ref, "virtualservice"); err != nil {
			return err
		}
		if _, ok := i.byRef[f.Service]; !ok || f.From == f.To || f.Step < 1 || f.Step > t.cfg.MaxStep || f.PeakRPS <= 0 || f.PeakRPS > 1e12 {
			return fmt.Errorf("invalid failover policy for %s", ref)
		}
		for _, name := range []string{f.Route, f.From, f.To, f.Cluster, f.RemoteService} {
			if !dns1123.MatchString(name) {
				return fmt.Errorf("invalid failover name for %s", ref)
			}
		}
	}
	t.version = "3-" + cpkit.MustHash(t.cfg)[7:31]
	t.p = i.p
	i.routes = t
	return nil
}

func (f FailoverRoute) current(vs virtualService, idx int) (int, error) {
	routes, dests := vs.httpRoutes()
	if idx < 0 || idx != routeIndex(routes, f.Route) || len(dests[idx]) != 2 {
		return 0, capability.NotApplied("expected configured failover route")
	}
	weights := map[string]int{}
	for _, d := range dests[idx] {
		if d.Subset != "" || d.Weight < 0 || d.Weight > 100 {
			return 0, capability.NotApplied("invalid failover destination")
		}
		weights[d.Host] = d.Weight
	}
	local, ok := weights[f.From]
	remote, found := weights[f.To]
	if !ok || !found || local+remote != 100 {
		return 0, capability.NotApplied("failover topology drift")
	}
	return remote, nil
}

func (t *traffic) headroom(ctx context.Context, f FailoverRoute) (int64, time.Time, error) {
	now := time.Now().UTC().Truncate(time.Second)
	oldest := now
	read := func(query string) (float64, error) {
		stamp, ok, err := t.p.scalarAt(ctx, "timestamp("+query+")", now)
		if err != nil || !ok || stamp < float64(now.Add(-quota.MaxObservationAge).Unix()) || stamp > float64(now.Unix()) {
			return 0, capability.NotApplied("missing or stale failover telemetry")
		}
		if at := time.UnixMilli(int64(stamp * 1000)); at.Before(oldest) {
			oldest = at
		}
		v, ok, err := t.p.scalarAt(ctx, query, now)
		if err != nil || !ok || v < 0 {
			return 0, capability.NotApplied("missing or invalid failover telemetry")
		}
		return v, nil
	}
	remote := fmt.Sprintf(`{cluster=%q,service=%q}`, f.Cluster, f.RemoteService)
	ready, err := read("harness_failover_ready" + remote)
	if err != nil {
		return 0, oldest, err
	}
	if ready != 1 {
		return 0, oldest, capability.NotApplied("remote service not ready")
	}
	rate, err := read(fmt.Sprintf(`harness_route_requests_per_second{service=%q,route=%q}`, f.Service, f.Route))
	if err != nil {
		return 0, oldest, err
	}
	if rate > float64(f.PeakRPS) {
		return 0, oldest, capability.NotApplied("route exceeds configured peak")
	}
	free, err := read("harness_failover_headroom_rps" + remote)
	if err != nil {
		return 0, oldest, err
	}
	if free > 1e12 {
		return 0, oldest, capability.NotApplied("invalid remote headroom")
	}
	return int64(free), oldest, nil
}

func (a *trafficShift) failoverQuote(ctx context.Context, p action.Plan, vs virtualService, idx int, args shiftArgs) ([]quota.Quote, error) {
	f, ok := a.t.cfg.Failover[p.TargetRef]
	if !ok {
		return nil, nil
	}
	old, err := f.current(vs, idx)
	if err != nil {
		return nil, err
	}
	delta := args.Weights[f.To] - old
	if delta <= 0 || delta > f.Step {
		return nil, capability.NotApplied("only bounded shifts to the configured remote are permitted")
	}
	free, at, err := a.t.headroom(ctx, f)
	if err != nil {
		return nil, err
	}
	need := (f.PeakRPS*int64(delta) + 99) / 100
	if free < need {
		return nil, fmt.Errorf("%w: insufficient remote RPS", quota.ErrExhausted)
	}
	return []quota.Quote{{Demand: quota.Demand{Resource: quota.ResourceTraffic, Cluster: f.Cluster, Scope: f.Cluster + "/" + f.RemoteService, Units: need}, Available: free, ObservedAt: at}}, nil
}
