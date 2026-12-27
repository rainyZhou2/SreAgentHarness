package localstore

import (
	"context"
	"slices"
	"sort"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/domain"
)

func (s *Store) KernelEffects(ctx context.Context, tenant string, targets []string, openOnly bool, limit int) ([]action.KernelEffect, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if limit < 1 || limit > 500 {
		limit = 100
	}
	var out []action.KernelEffect
	for _, e := range s.effects {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		effect := action.KernelEffect{ID: e.Key, RunID: e.RunID, StepID: e.StepID, Target: e.Target, State: e.State, LastCheckAt: &e.LastCheckAt}
		if effect.Open() && (e.TenantID == "" || e.Target == "") && (e.TenantID == "" || e.TenantID == tenant) {
			return nil, domain.ErrUnknownEffect
		}
		if e.TenantID != tenant || !slices.Contains(targets, e.Target) {
			continue
		}
		if openOnly && !effect.Open() {
			continue
		}
		out = append(out, effect)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].LastCheckAt.Equal(*out[j].LastCheckAt) {
			return out[i].ID > out[j].ID
		}
		return out[i].LastCheckAt.After(*out[j].LastCheckAt)
	})
	return out[:min(limit, len(out))], nil
}
