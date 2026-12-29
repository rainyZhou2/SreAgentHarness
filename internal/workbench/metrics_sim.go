package workbench

import (
	"context"
	"fmt"
	"net/url"
	"sort"
	"sync"
	"time"

	"go-sre-harness/internal/outcome"
)

// seriesKey identifies one simulated series. An empty target is the legacy
// untargeted series of a source and query.
type seriesKey struct{ source, query, target string }

type simPoint struct {
	event time.Time
	t     time.Time
	v     float64
	gap   bool
}

// simEffect is an action's influence on a series, kept apart from the
// natural (scripted) trajectory so the trajectory can resume after a hold.
type simEffect struct {
	from  time.Time
	until time.Time // zero: open-ended
	v     float64
}

type simSeries struct {
	natural []simPoint
	effects []simEffect
	// readers are the targets that read an untargeted series; a second
	// distinct reader makes the series ambiguous.
	readers map[string]bool
}

// at returns the value at t: the latest active effect wins, otherwise the
// latest natural point at or before t. Gaps and times before the first
// point have no data.
func (s *simSeries) at(t time.Time) (float64, bool) {
	var eff *simEffect
	for i := range s.effects {
		e := &s.effects[i]
		if e.from.After(t) || (!e.until.IsZero() && !t.Before(e.until)) {
			continue
		}
		if eff == nil || !e.from.Before(eff.from) {
			eff = e
		}
	}
	if eff != nil {
		return eff.v, true
	}
	i := sort.Search(len(s.natural), func(i int) bool { return s.natural[i].t.After(t) }) - 1
	if i < 0 || s.natural[i].gap {
		return 0, false
	}
	return s.natural[i].v, true
}

// simMetrics is a scripted metric source keyed by source, query and target.
type simMetrics struct {
	mu     sync.Mutex
	series map[seriesKey]*simSeries
}

func newSimMetrics(start time.Time, ss []Series) *simMetrics {
	m := &simMetrics{series: map[seriesKey]*simSeries{}}
	for _, s := range ss {
		k := seriesKey{s.Source, s.Query, s.Target}
		sim := m.series[k]
		if sim == nil {
			sim = &simSeries{}
			m.series[k] = sim
		}
		for _, p := range s.Points {
			sim.natural = append(sim.natural, simPoint{event: start.Add(p.At.D()), t: start.Add(visibleAt(p.At, p.AvailableAt).D()), v: p.V, gap: p.Gap})
		}
	}
	for _, sim := range m.series {
		sort.SliceStable(sim.natural, func(i, j int) bool { return sim.natural[i].t.Before(sim.natural[j].t) })
		latest := sim.natural[:0]
		for _, point := range sim.natural {
			if len(latest) == 0 || !point.event.Before(latest[len(latest)-1].event) {
				latest = append(latest, point)
			}
		}
		sim.natural = latest
	}
	return m
}

// apply records an action effect at time at. actionTarget is the target of
// the action plan, used when neither the effect nor a legacy series pins
// the observed target.
func (m *simMetrics) apply(e MetricEffect, actionTarget string, at time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	target := e.Target
	if target == "" {
		if _, legacy := m.series[seriesKey{e.Source, e.Query, ""}]; !legacy {
			target = actionTarget
		}
	}
	k := seriesKey{e.Source, e.Query, target}
	s := m.series[k]
	if s == nil {
		s = &simSeries{}
		m.series[k] = s
	}
	eff := simEffect{from: at, v: e.V}
	if e.Hold > 0 {
		eff.until = at.Add(e.Hold.D())
	}
	s.effects = append(s.effects, eff)
}

// lookup resolves the series a query reads. A targeted query never falls
// back to another target's series; an untargeted (legacy) series serves a
// single target only.
func (m *simMetrics) lookup(source, query, target string) (*simSeries, string, error) {
	if target != "" {
		if s, ok := m.series[seriesKey{source, query, target}]; ok {
			return s, target, nil
		}
	}
	if s, ok := m.series[seriesKey{source, query, ""}]; ok {
		if target != "" {
			if s.readers == nil {
				s.readers = map[string]bool{}
			}
			s.readers[target] = true
			if len(s.readers) > 1 {
				return nil, "", fmt.Errorf("bench: untargeted series %s %q is read for several targets; set target on the series", source, query)
			}
		}
		return s, "", nil
	}
	for k := range m.series {
		if k.source == source && k.query == query {
			return nil, "", fmt.Errorf("bench: no series for %s %q target %q", source, query, target)
		}
	}
	return nil, "", fmt.Errorf("bench: no series for %s %q", source, query)
}

func (m *simMetrics) source(name string) outcome.MetricSource { return metricSource{m: m, name: name} }

type metricSource struct {
	m    *simMetrics
	name string
}

// QueryRange samples the step function of the queried target over
// [start, end].
func (s metricSource) QueryRange(_ context.Context, q outcome.MetricQuery) (outcome.MetricResult, error) {
	s.m.mu.Lock()
	defer s.m.mu.Unlock()
	series, target, err := s.m.lookup(s.name, q.Query, q.TargetRef)
	if err != nil {
		return outcome.MetricResult{}, err
	}
	step := max(15*time.Second, q.End.Sub(q.Start)/500)
	var out []outcome.Sample
	for t := q.Start; !t.After(q.End); t = t.Add(step) {
		if v, ok := series.at(t); ok {
			out = append(out, outcome.Sample{T: t, V: v})
		}
	}
	ref := fmt.Sprintf("bench://%s/%s", s.name, q.Query)
	if target != "" {
		ref += "?target=" + url.QueryEscape(target)
	}
	return outcome.MetricResult{Samples: out, EvidenceRef: ref}, nil
}

// metricRegistry resolves sources (unknown names have no data).
type metricRegistry struct{ m *simMetrics }

func (r metricRegistry) Metric(name string) (outcome.MetricSource, bool) {
	return r.m.source(name), true
}
