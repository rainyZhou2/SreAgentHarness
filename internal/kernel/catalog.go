package kernel

import (
	"math"
	"slices"
	"strconv"

	"go-sre-harness/internal/tools"
)

type catalogScopeKey struct{}

func (g goalDoc) restricted() bool {
	return g.Context != nil && (g.Context.ReadOnly || g.Context.ToolsRestricted) || g.Flow != nil && len(g.Flow.Tools) > 0
}

func (g goalDoc) allows(d tools.Descriptor) bool {
	if g.Context != nil && g.Context.ReadOnly && d.Risk.HasSideEffects() {
		return false
	}
	if d.Name != LoadToolsName && !g.Context.ToolAllowed(d.Name) {
		return false
	}
	return g.Flow == nil || len(g.Flow.Tools) == 0 || slices.Contains(g.Flow.Tools, d.Name)
}

func (g goalDoc) catalog(ds []tools.Descriptor) []tools.Descriptor {
	if !g.restricted() {
		return ds
	}
	return slices.DeleteFunc(ds, func(d tools.Descriptor) bool { return !g.allows(d) })
}

func operatingScore(d tools.Descriptor) float64 {
	score := 0.0
	if s, err := strconv.ParseFloat(d.Labels["success_rate"], 64); err == nil && s >= 0 && s <= 1 {
		score += s - 0.5
	}
	for _, key := range []string{"p95_ms", "cost_micros"} {
		if value, err := strconv.ParseUint(d.Labels[key], 10, 64); err == nil {
			score -= 0.1 * math.Log1p(float64(value))
		}
	}
	return score
}
