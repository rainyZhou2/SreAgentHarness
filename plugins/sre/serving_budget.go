package sre

import (
	"context"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
	"time"

	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/quota"
)

func (a *servingScale) scaleOutBudget(ctx context.Context, sp scalePlan) ([]quota.Quote, error) {
	gpr := sp.pool.GPUsPerReplica
	if gpr == 0 {
		gpr = sp.svc.GPUsPerReplica
	}
	delta := int64(sp.to) - int64(sp.cur)
	if gpr <= 0 || delta <= 0 || delta > math.MaxInt64/int64(gpr) {
		return nil, capability.NotApplied("a valid gpus_per_replica is required for scale-out")
	}
	need := delta * int64(gpr)
	evaluation := time.Now()
	quote, err := a.capacity(ctx, sp, int64(gpr), delta)
	if err != nil {
		return nil, err
	}
	series := "DCGM_FI_DEV_GPU_UTIL"
	idle := `DCGM_FI_DEV_GPU_UTIL{pod=""}`
	if profile, ok := strings.CutPrefix(quote.Device, "nvidia.com/mig-"); ok {
		series = fmt.Sprintf(`DCGM_FI_DEV_GPU_UTIL{GPU_I_PROFILE=%q}`, profile)
		idle = fmt.Sprintf(`DCGM_FI_DEV_GPU_UTIL{GPU_I_PROFILE=%q,pod=""}`, profile)
	}
	sample, ok, err := a.i.p.scalarAt(ctx, "min(timestamp("+series+"))", evaluation)
	if err != nil || !ok || sample <= 0 || sample > float64(evaluation.Unix()+1) {
		return nil, capability.NotApplied("GPU observation time is unavailable")
	}
	at := time.UnixMilli(int64(sample * 1000)).UTC()
	if age := time.Since(at); age < 0 || age > quota.MaxObservationAge {
		return nil, fmt.Errorf("%w: stale GPU observation", quota.ErrExhausted)
	}
	free, aligned, err := a.alignedIdleGPUs(ctx, idle, &quote, int64(gpr), evaluation)
	if err != nil {
		return nil, err
	}
	if aligned < need {
		return nil, fmt.Errorf("%w: scaling out needs %d co-located schedulable idle GPUs (%d per replica), %d available across eligible nodes (%.0f raw idle)",
			quota.ErrExhausted, need, gpr, aligned, free)
	}
	quote.ObservedAt = at
	quote.PhysicalLimit = int64(free)
	quote.Available = aligned
	if cap := sp.pool.MaxPendingGPUs; cap > 0 {
		if need > cap {
			return nil, capability.NotApplied("request exceeds tenant pool GPU limit")
		}
		quote.Available = min(quote.Available, cap)
	}
	quotes := []quota.Quote{quote}
	c := sp.svc.Cost
	if c == nil || c.MaxHourlyUSD <= 0 {
		return quotes, nil
	}
	expr, err := sp.svc.expr("gpu_count")
	if err != nil {
		return nil, capability.BeforeWrite(err)
	}
	cur, ok, err := a.i.p.scalarAt(ctx, expr, evaluation)
	if err != nil || !ok || !validGPUCount(cur) {
		return nil, capability.NotApplied("the current GPU count cannot be read; the cost guard needs it")
	}
	price, err := usdMicros(c.GPUHourUSD, true)
	if err != nil || price <= 0 || need > math.MaxInt64/price || int64(cur) > math.MaxInt64/price {
		return nil, capability.NotApplied("invalid GPU hourly cost")
	}
	limit, err := usdMicros(c.MaxHourlyUSD, false)
	if err != nil {
		return nil, capability.BeforeWrite(err)
	}
	available := limit - int64(cur)*price
	if need*price > available {
		return nil, fmt.Errorf("%w: hourly cost would be $%.2f, the budget is $%.2f", quota.ErrExhausted, c.HourlyUSD(cur+float64(need)), c.MaxHourlyUSD)
	}
	return append(quotes, quota.Quote{Demand: quota.Demand{Resource: quota.ResourceHourlyCost, Scope: sp.svc.Ref, Units: need * price}, Available: available, ObservedAt: at}), nil
}

// alignedIdleGPUs reconciles Kubernetes node placement with DCGM idle device
// telemetry on the same eligible nodes (§6.3 Counterexample B).
//
// When DCGM reports per-host or per-device labels (Hostname, node, or
// kubernetes_node), each eligible node's free capacity is intersected with its
// co-located idle device count:
//
//	floor(min(schedulable_free, dcgm_idle_on_node) / gpus_per_replica) * gpus_per_replica
//
// Legacy aggregate-only mocks that return no host labels on idle series fall
// back to count(idle) bounded by quote.Available.
func (a *servingScale) alignedIdleGPUs(ctx context.Context, idle string, quote *quota.Quote, gpr int64, evaluation time.Time) (rawIdle float64, aligned int64, err error) {
	byHost, err := a.i.p.instant(ctx, "count by (Hostname, node, kubernetes_node, GPU_I_PROFILE) ("+idle+")", evaluation)
	if err == nil && len(byHost) > 0 {
		hostFree := map[string]int64{}
		hasHostLabels := false
		var totalIdle float64
		for _, s := range byHost {
			if !validGPUCount(s.Value) {
				return 0, 0, capability.NotApplied("free GPU capacity cannot be read")
			}
			totalIdle += s.Value
			host := firstHostLabel(s.Labels)
			if host != "" {
				hasHostLabels = true
				hostFree[strings.ToLower(host)] += int64(s.Value)
			}
		}
		if hasHostLabels {
			var kept []quota.NodeCapacity
			var sum int64
			for _, n := range quote.Nodes {
				key := strings.ToLower(n.Name)
				if key == "" {
					key = strings.ToLower(n.UID)
				}
				phys := hostFree[key]
				colocated := (min(n.Free, phys) / gpr) * gpr
				if colocated <= 0 {
					continue
				}
				n.Free = colocated
				kept = append(kept, n)
				sum += colocated
			}
			quote.Nodes = kept
			return totalIdle, sum, nil
		}
	}
	free, ok, err := a.i.p.scalarAt(ctx, "count("+idle+")", evaluation)
	if err != nil || !validGPUCount(free) {
		return 0, 0, capability.NotApplied("free GPU capacity cannot be read")
	}
	if !ok {
		return 0, 0, nil
	}
	return free, (min(quote.Available, int64(free)) / gpr) * gpr, nil
}

func firstHostLabel(labels map[string]string) string {
	for _, k := range []string{"Hostname", "node", "kubernetes_node"} {
		if v := strings.TrimSpace(labels[k]); v != "" {
			return v
		}
	}
	return ""
}

func validGPUCount(n float64) bool {
	return n >= 0 && n <= 1<<53-1 && n == math.Trunc(n)
}

// Round consumption up and the limit down at the ledger's microdollar precision.
func usdMicros(usd float64, up bool) (int64, error) {
	v, ok := new(big.Rat).SetString(strconv.FormatFloat(usd, 'f', -1, 64))
	if !ok || v.Sign() < 0 {
		return 0, fmt.Errorf("invalid hourly USD value")
	}
	v.Mul(v, big.NewRat(1_000_000, 1))
	n := new(big.Int).Quo(v.Num(), v.Denom())
	if up && !v.IsInt() {
		n.Add(n, big.NewInt(1))
	}
	if !n.IsInt64() {
		return 0, fmt.Errorf("hourly USD amount exceeds ledger range")
	}
	return n.Int64(), nil
}
