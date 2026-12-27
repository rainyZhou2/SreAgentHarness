package orchestration

import (
	"context"
	"fmt"
	"time"

	"go-sre-harness/internal/evidence"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/work"
)

type TrialRequest struct {
	Intervention evidence.Intervention
	ControlFirst bool
}

type TrialMeasurement struct {
	Context string
	Trial   evidence.MatchedTrial
}

// MeasureTrial runs an isolated pair. The adapter owns resource cleanup and
// uses the action ID and order as its retry identity.
type MeasureTrial func(context.Context, TrialRequest) (TrialMeasurement, error)

func measureTrials(ctx context.Context, c evidence.Intervention, run MeasureTrial) (evidence.Reproduction, error) {
	var p evidence.Reproduction
	if run == nil {
		return p, fmt.Errorf("%w: missing experiment adapter", evidence.ErrInvalid)
	}
	for i := range p.Trials {
		if err := ctx.Err(); err != nil {
			return p, err
		}
		req := TrialRequest{Intervention: c, ControlFirst: i == 1}
		m, err := run(ctx, req)
		if err != nil {
			return p, fmt.Errorf("measure pair %d: %w", i+1, err)
		}
		if m.Trial.ControlFirst != req.ControlFirst || m.Context == "" || i > 0 && p.Context != m.Context {
			return p, fmt.Errorf("%w: trial order or context mismatch", evidence.ErrInvalid)
		}
		p.Context = m.Context
		p.Trials[i] = m.Trial
	}
	return p, ctx.Err()
}

func (s *Service) RunExperiment(ctx context.Context, tenant, actionID, objective string, observed float64, run MeasureTrial) (evidence.Hypothesis, error) {
	return s.runExperiment(ctx, tenant, actionID, objective, BreachMeasurement{Ratio: observed}, run)
}

func (s *Service) runExperiment(ctx context.Context, tenant, actionID, objective string, b BreachMeasurement, run MeasureTrial) (evidence.Hypothesis, error) {
	var zero evidence.Hypothesis
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	a, err := s.Store.GetAction(ctx, tenant, actionID)
	if err != nil {
		return zero, err
	}
	w, err := s.Store.GetWork(ctx, tenant, a.WorkID)
	if err != nil {
		return zero, err
	}
	c, err := verifiedChange(w, a)
	if err != nil {
		return zero, err
	}
	perf, ok := experimentBreach(w, objective, b)
	if !ok {
		return zero, fmt.Errorf("%w: experiment requires a breached objective", evidence.ErrInvalid)
	}
	p, err := measureTrials(ctx, c, run)
	if err != nil {
		return zero, err
	}
	p.Objective, p.ObservedRatio, p.Performance = objective, b.Ratio, perf
	return s.RecordReproduction(ctx, tenant, actionID, p)
}

func breachedRatio(w work.Work, objective string, observed float64) (float64, bool) {
	o, ok := experimentObjective(w, objective, "")
	if !ok || !(observed > 0 && observed <= 1) {
		return 0, false
	}
	return o.Metric.Threshold, observed > o.Metric.Threshold
}

func experimentBreach(w work.Work, objective string, b BreachMeasurement) (*outcome.Performance, bool) {
	if b.Measure == "" {
		_, ok := breachedRatio(w, objective, b.Ratio)
		return nil, ok && b.Value == nil
	}
	o, ok := experimentObjective(w, objective, b.Measure)
	if !ok || b.Value == nil || b.Ratio != 0 {
		return nil, false
	}
	p := &outcome.Performance{Measure: b.Measure, Operator: o.Metric.Operator, Threshold: o.Metric.Threshold, Observed: *b.Value}
	return p, p.Breached()
}

func experimentObjective(w work.Work, objective, measure string) (outcome.Objective, bool) {
	if w.Kind != work.KindIncident || w.Goal.Success == nil {
		return outcome.Objective{}, false
	}
	for _, o := range w.Goal.Success.AllOf {
		if o.ID == objective && o.Kind == outcome.KindMetric && o.Metric != nil && !o.Optional {
			m := o.Metric
			if m.Experiment != measure {
				return o, false
			}
			if measure != "" {
				return o, (outcome.Performance{Measure: measure, Operator: m.Operator, Threshold: m.Threshold}).Valid()
			}
			return o, m.Operator == outcome.OpLTE && m.Threshold >= 0 && m.Threshold < 1
		}
	}
	return outcome.Objective{}, false
}
