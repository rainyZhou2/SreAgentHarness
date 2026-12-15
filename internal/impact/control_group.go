package impact

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"go-sre-harness/internal/cpkit"
)

// SubjectChangeView summarizes the most recent visible change touching a subject
// within the investigation window.
type SubjectChangeView struct {
	SubjectRef  string    `json:"subject_ref"`
	Distance    int       `json:"distance"`
	ChangeID    string    `json:"change_id"`
	Category    string    `json:"category"`
	BeforeRef   string    `json:"before_ref,omitempty"`
	AfterRef    string    `json:"after_ref,omitempty"`
	EffectiveAt time.Time `json:"effective_at"`
}

// ControlGroupReport contrasts changed subjects against unchanged peer subjects
// (counterexamples) under a strict historical asOf cutoff (§9.1 #4).
type ControlGroupReport struct {
	Subject               string              `json:"subject"`
	WindowStart           time.Time           `json:"window_start"`
	AsOf                  time.Time           `json:"as_of"`
	Leads                 []Lead              `json:"leads"`
	ChangedSubjects       []SubjectChangeView `json:"changed_subjects,omitempty"`
	UnchangedControlGroup []string            `json:"unchanged_control_group,omitempty"`
	SimultaneousChanges   bool                `json:"simultaneous_changes"`
	CounterexampleChecks  []string            `json:"counterexample_checks,omitempty"`
}

// FilterChangesAsOf drops changes that started or were recorded after asOf so
// historical replay and time-bounded investigation never leak future releases.
func FilterChangesAsOf(changes []Change, asOf time.Time) []Change {
	if asOf.IsZero() {
		return append([]Change(nil), changes...)
	}
	out := make([]Change, 0, len(changes))
	for _, c := range changes {
		if c.StartedAt.After(asOf) {
			continue
		}
		if !c.RecordedAt.IsZero() && c.RecordedAt.After(asOf) {
			continue
		}
		cp := c
		if cp.EndedAt != nil && cp.EndedAt.After(asOf) {
			cp.EndedAt = nil
		}
		out = append(out, cp)
	}
	return out
}

// BuildControlGroup correlates changes up to asOf and partitions candidate and
// neighborhood subjects into changed subjects and an unchanged control group.
func BuildControlGroup(s Symptom, candidates []string, changes []Change, neighbors map[string]int, asOf time.Time) ControlGroupReport {
	window, after := s.Window, s.After
	if window <= 0 {
		window = 2 * time.Hour
	}
	if after <= 0 {
		after = 5 * time.Minute
	}
	cutoff := asOf
	if cutoff.IsZero() && !s.StartedAt.IsZero() {
		cutoff = s.StartedAt.Add(after)
	}
	windowStart := s.StartedAt.Add(-window)
	visible := FilterChangesAsOf(changes, cutoff)

	peerMap := map[string]int{}
	if s.Subject != "" {
		peerMap[s.Subject] = 0
	}
	for k, d := range neighbors {
		if cur, ok := peerMap[k]; !ok || d < cur {
			peerMap[k] = d
		}
	}
	for _, raw := range candidates {
		ref, err := cpkit.NormalizeRef(raw)
		if err != nil {
			continue
		}
		if _, ok := peerMap[ref]; !ok {
			peerMap[ref] = 1
		}
	}

	leads := Correlate(s, visible, peerMap)
	latestBySubject := map[string]SubjectChangeView{}
	upperBound := s.StartedAt.Add(after)
	if !cutoff.IsZero() && cutoff.Before(upperBound) {
		upperBound = cutoff
	}

	for _, c := range visible {
		if c.StartedAt.Before(windowStart) || c.StartedAt.After(upperBound) {
			continue
		}
		eff := c.StartedAt
		if c.EndedAt != nil && !c.EndedAt.After(upperBound) {
			eff = *c.EndedAt
		}
		for _, sub := range c.AffectedSubjects {
			dist, ok := peerMap[sub]
			if !ok {
				continue
			}
			prev, exists := latestBySubject[sub]
			if !exists || eff.After(prev.EffectiveAt) || (eff.Equal(prev.EffectiveAt) && c.ID > prev.ChangeID) {
				latestBySubject[sub] = SubjectChangeView{
					SubjectRef:  sub,
					Distance:    dist,
					ChangeID:    c.ID,
					Category:    c.Category,
					BeforeRef:   c.BeforeRef,
					AfterRef:    c.AfterRef,
					EffectiveAt: eff,
				}
			}
		}
	}

	allPeers := make([]string, 0, len(peerMap))
	for sub := range peerMap {
		allPeers = append(allPeers, sub)
	}
	sort.Strings(allPeers)

	var changed []SubjectChangeView
	var unchanged []string
	distinctChangeIDs := map[string]bool{}
	for _, sub := range allPeers {
		if view, ok := latestBySubject[sub]; ok {
			changed = append(changed, view)
			distinctChangeIDs[view.ChangeID] = true
		} else {
			unchanged = append(unchanged, sub)
		}
	}

	simultaneous := len(distinctChangeIDs) > 1 || len(changed) > 1
	var checks []string
	if len(unchanged) > 0 && len(changed) > 0 {
		sample := unchanged
		if len(sample) > 4 {
			sample = sample[:4]
		}
		checks = append(checks,
			fmt.Sprintf("compare error/latency golden metrics on changed subjects against unchanged control group (%s)", strings.Join(sample, ", ")),
			"if unchanged control subjects exhibit the same anomaly amplitude, refute single-change causation and inspect shared upstream/traffic/infra factors",
		)
	}
	if simultaneous {
		checks = append(checks, "multiple concurrent changes detected in window: isolate per-subject version onset timestamps before attributing root cause")
	}

	return ControlGroupReport{
		Subject:               s.Subject,
		WindowStart:           windowStart,
		AsOf:                  cutoff,
		Leads:                 leads,
		ChangedSubjects:       changed,
		UnchangedControlGroup: unchanged,
		SimultaneousChanges:   simultaneous,
		CounterexampleChecks:  checks,
	}
}

// AnalyzeWithControlGroup loads changes across the dependency neighborhood and
// explicit peer subjects (e.g. sibling regions/shards/deployments), enforces
// the historical asOf cutoff, and constructs the unchanged control group.
func AnalyzeWithControlGroup(ctx context.Context, store Store, topo Topology, tenantID string, s Symptom, peerSubjects []string, asOf time.Time) (ControlGroupReport, error) {
	subject, err := cpkit.NormalizeRef(s.Subject)
	if err != nil {
		return ControlGroupReport{}, fmt.Errorf("%w: subject must be a resource ref", ErrInvalid)
	}
	s.Subject = subject
	if s.StartedAt.IsZero() {
		if !asOf.IsZero() {
			s.StartedAt = asOf
		} else {
			s.StartedAt = time.Now().UTC()
		}
	}
	if s.Window <= 0 {
		s.Window = 2 * time.Hour
	}
	if s.Window > 7*24*time.Hour {
		return ControlGroupReport{}, fmt.Errorf("%w: window exceeds 7 days", ErrInvalid)
	}
	neighbors := map[string]int{subject: 0}
	if topo != nil {
		if n, err := topo.Neighbors(ctx, tenantID, subject, 2); err == nil {
			for k, v := range n {
				neighbors[k] = v
			}
		}
	}
	normalizedPeers := make([]string, 0, len(peerSubjects))
	for _, p := range peerSubjects {
		ref, err := cpkit.NormalizeRef(p)
		if err != nil {
			return ControlGroupReport{}, fmt.Errorf("%w: peer subject %q must be a resource ref", ErrInvalid, p)
		}
		normalizedPeers = append(normalizedPeers, ref)
		if _, ok := neighbors[ref]; !ok {
			neighbors[ref] = 1
		}
	}
	querySubjects := make([]string, 0, len(neighbors))
	for k := range neighbors {
		querySubjects = append(querySubjects, k)
	}
	sort.Strings(querySubjects)
	if len(querySubjects) > 100 {
		querySubjects = querySubjects[:100]
	}

	upper := s.StartedAt.Add(10 * time.Minute)
	if !asOf.IsZero() && asOf.Before(upper) {
		upper = asOf
	}
	changes, err := store.ChangesFor(ctx, tenantID, querySubjects, s.StartedAt.Add(-s.Window), upper, 200)
	if err != nil {
		return ControlGroupReport{}, err
	}
	return BuildControlGroup(s, normalizedPeers, changes, neighbors, asOf), nil
}
