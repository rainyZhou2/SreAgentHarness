package sre

import (
	"context"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"time"

	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/quota"
)

func (a *servingScale) scaleOutBudget(ctx context.Context, sp *scalePlan) ([]quota.Quote, error) {
	gpr := sp.pool.GPUsPerReplica
	if gpr == 0 {
		gpr = sp.svc.GPUsPerReplica
	}
	delta := int64(sp.to) - int64(sp.cur)
	if gpr <= 0 || delta <= 0 || delta > math.MaxInt64/int64(gpr) {
		return nil, capability.NotApplied("a valid gpus_per_replica is required for scale-out")
	}
	need := delta * int64(gpr)
	quote, usage, err := a.capacity(ctx, sp, int64(gpr), delta)
	if err != nil {
		return nil, err
	}
	evaluation := time.Now().UTC().Truncate(time.Second)
	sp.deviceDigest, err = a.i.p.alignedIdleGPUs(ctx, &quote, usage, evaluation)
	if err != nil {
		return nil, err
	}
	if quote.InventoryEpoch > 0 {
		if quote.InventoryAsOf.Before(quote.ObservedAt) {
			quote.ObservedAt = quote.InventoryAsOf
		}
		sp.deviceDigest = cpkit.MustHash([]string{sp.deviceDigest, sp.scopeHash, sp.podSetHash})
	}
	if quote.Available < need {
		return nil, fmt.Errorf("%w: scaling out needs %d co-located schedulable idle GPUs (%d per replica), %d available across eligible nodes", quota.ErrExhausted, need, gpr, quote.Available)
	}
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
	cur, err := a.i.p.checkedScalar(ctx, expr, evaluation)
	if err != nil || !validSampleCount(cur) {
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
	return append(quotes, quota.Quote{Demand: quota.Demand{Resource: quota.ResourceHourlyCost, Scope: sp.svc.Ref, Units: need * price}, Available: available, ObservedAt: quote.ObservedAt}), nil
}

func validSampleCount(n float64) bool {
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
