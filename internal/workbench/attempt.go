package workbench

import (
	"fmt"

	"go-sre-harness/internal/action"
)

type SimGPU struct {
	Need int64 `json:"need"`
	Free int64 `json:"free"`
}
type Attempt struct {
	Target  string `json:"target,omitempty"`
	Outcome string `json:"outcome"`
	Inspect string `json:"inspect,omitempty"`
}

func (a Attempt) inspection() string { return firstNonEmpty(a.Inspect, a.Outcome, "applied") }

func (e *simExecutor) bind(p action.Plan) (Attempt, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if a, ok := e.bound[p.EffectKey]; ok {
		return a, nil
	}
	if e.bound == nil {
		e.bound = map[string]Attempt{}
	}
	a := Attempt{Outcome: e.spec.Outcome, Inspect: e.spec.Inspect}
	if len(e.spec.Attempts) > 0 {
		if e.calls >= len(e.spec.Attempts) {
			return a, fmt.Errorf("%w: unrecorded dispatch", action.ErrNotApplied)
		}
		a = e.spec.Attempts[e.calls]
		if a.Target != "" && a.Target != p.TargetRef {
			return a, fmt.Errorf("%w: recorded target changed", action.ErrNotApplied)
		}
	}
	e.bound[p.EffectKey] = a
	e.calls++
	return a, nil
}
