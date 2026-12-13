package experience

import (
	"cmp"
	"math"
	"slices"
)

type Effect struct {
	ActionID string      `json:"action_id"`
	Before   Measurement `json:"before"`
	After    Measurement `json:"after"`
	Delta    float64     `json:"delta"`
}

func (s Sample) effects() []Effect {
	if s.Unresolved || s.Incomplete {
		return nil
	}
	var applied *Change
	for i := range s.Actions {
		if !s.Actions[i].Applied {
			continue
		}
		if applied != nil {
			return nil
		}
		applied = &s.Actions[i]
	}
	if applied == nil || applied.Dispatched == nil || applied.Restore {
		return nil
	}
	at := *applied.Dispatched
	pairs := map[[2]string]Effect{}
	for _, m := range s.Measurements {
		if (m.WorkID != s.WorkID && m.WorkID != applied.WorkID) || m.From == nil || m.Through == nil || m.From.After(*m.Through) || m.Through.After(m.At) {
			continue
		}
		key := [2]string{m.WorkID, m.ID}
		p := pairs[key]
		if !m.At.After(at) && (p.Before.Through == nil || m.Through.After(*p.Before.Through)) {
			p.Before = m
		}
		if m.From.After(at) && (p.After.Through == nil || m.Through.Before(*p.After.Through)) {
			p.After = m
		}
		pairs[key] = p
	}
	var out []Effect
	for _, p := range pairs {
		if p.Before.Through == nil || p.After.Through == nil {
			continue
		}
		p.ActionID = applied.ID
		p.Delta = p.After.Value - p.Before.Value
		if !math.IsInf(p.Delta, 0) {
			out = append(out, p)
		}
	}
	slices.SortFunc(out, func(a, b Effect) int {
		if c := cmp.Compare(a.Before.WorkID, b.Before.WorkID); c != 0 {
			return c
		}
		return cmp.Compare(a.Before.ID, b.Before.ID)
	})
	return out
}
