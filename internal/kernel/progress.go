package kernel

import (
	"encoding/json"
	"slices"
	"sort"
	"strings"
	"time"

	"go-sre-harness/internal/artifact"
	"go-sre-harness/internal/cognitive"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/verify"
)

func scopedCallKey(l domain.Lease, name, version string, args json.RawMessage) string {
	// GoalRef binds the pinned services, target and time window, including on replay.
	return callKey(name, args) + "\x00" + artifact.Hash(mustJSON([]string{l.TenantID, l.RunID, l.GoalRef, l.Subject, l.Environment, version}))
}

type progress struct {
	domain.EvidenceProgress
	observed bool
}
type observedWindow struct{ start, end time.Time }
type evidenceGroup struct {
	verify.MetricSample
	SourceRef      string            `json:"source_ref"`
	EvidenceID     string            `json:"evidence_id"`
	Conflict       bool              `json:"conflict"`
	Contradictions []json.RawMessage `json:"contradictions"`
	Subjects       []string          `json:"subjects"`
}

func (g evidenceGroup) identify(o domain.Observation) (string, observedWindow) {
	if g.Complete && g.Metric != "" && g.TargetUID != "" && g.Cluster != "" && g.Unit != "" && g.Aggregation != "" && g.Dimensions != nil && !g.Start.IsZero() && g.Start.Before(g.End) && g.Value != nil {
		window := observedWindow{g.Start, g.End}
		g.Start, g.End = time.Time{}, time.Time{}
		return artifact.Hash(mustJSON(g.MetricIdentity)), window
	}
	if g.SourceRef != "" || g.EvidenceID != "" {
		key := g.SourceRef
		if key == "" {
			key = g.EvidenceID
		}
		return artifact.Hash(mustJSON([]string{g.Cluster, g.TargetUID, key})), observedWindow{}
	}
	if b, err := cpkit.CanonicalJSON(o.Content); err == nil {
		return artifact.Hash(b), observedWindow{}
	}
	return resultHash(o), observedWindow{}
}
func covered(windows []observedWindow) int64 {
	sort.Slice(windows, func(i, j int) bool { return windows[i].start.Before(windows[j].start) })
	var end time.Time
	var ms int64
	for _, w := range windows {
		if !w.end.After(end) {
			continue
		}
		if w.start.Before(end) {
			w.start = end
		}
		ms += w.end.Sub(w.start).Milliseconds()
		end = w.end
	}
	return ms
}

func measureProgress(obs []domain.Observation, previous domain.EvidenceProgress, step int64) progress {
	p := progress{EvidenceProgress: domain.EvidenceProgress{Step: step}}
	seen, conflicts := map[string]bool{}, map[string]bool{}
	before, all := map[string][]observedWindow{}, map[string][]observedWindow{}
	subjects := map[string][]string{}
	for _, o := range obs {
		fresh := o.StepSeq > previous.Step
		p.observed = p.observed || fresh
		if o.Outcome != "ok" || o.Tool == domain.MemorySearchToolName || o.Tool == LoadToolsName || o.Tool == verify.ReviewToolName || len(o.Content) == 0 || len(o.Injection) > 0 {
			continue
		}
		var group evidenceGroup
		if json.Unmarshal(o.Content, &group) != nil {
			group = evidenceGroup{}
		}
		id, window := group.identify(o)
		ref := cognitive.ObsPartRef(o.StepSeq, o.Part)
		if fresh && !seen[id] {
			p.NewEvidenceIDs = append(p.NewEvidenceIDs, ref)
		}
		seen[id] = true
		if !window.start.IsZero() {
			all[id] = append(all[id], window)
			if !fresh {
				before[id] = append(before[id], window)
			}
		}
		if !conflicts[id] && (group.Conflict || len(group.Contradictions) > 0) {
			conflicts[id] = true
			p.OpenConflicts = append(p.OpenConflicts, ref)
			if fresh {
				p.Contradictions = append(p.Contradictions, ref)
			}
		}
		if len(group.Subjects) > 0 && len(group.Subjects) <= 128 {
			old := subjects[id]
			group.Subjects = domain.NormalizeServices(group.Subjects)
			if fresh && len(old) > len(group.Subjects) && !slices.ContainsFunc(group.Subjects, func(s string) bool { return !slices.Contains(old, s) }) {
				for _, s := range group.Subjects {
					if len(s) <= 128 && !slices.Contains(p.NarrowedSubjects, s) {
						p.NarrowedSubjects = append(p.NarrowedSubjects, s)
					}
				}
			}
			subjects[id] = group.Subjects
		}
	}
	for id, windows := range all {
		p.CoverageDeltaMS += covered(windows) - covered(before[id])
	}
	return p
}

func (p *progress) finish(last domain.EvidenceProgress, ledger []cognitive.LedgerEntry, hypotheses []domain.Hypothesis, cost *int64) {
	p.ObservedCostMicros = cost
	if cost != nil && last.ObservedCostMicros != nil && *cost >= *last.ObservedCostMicros {
		delta := *cost - *last.ObservedCostMicros
		p.CostDeltaMicros = &delta
	}
	for _, h := range hypotheses {
		if strings.EqualFold(h.Status, "VERIFIED") || strings.EqualFold(h.Status, "REFUTED") {
			if slices.ContainsFunc(ledger, func(e cognitive.LedgerEntry) bool { return e.ID == h.ID && e.Status == "UNVERIFIED" }) {
				p.ResolvedHypotheses = append(p.ResolvedHypotheses, h.ID)
			}
		}
	}
	p.Streak, p.ShadowAction = 0, ""
	if !p.observed || len(p.NewEvidenceIDs)+len(p.NarrowedSubjects)+len(p.Contradictions)+len(p.ResolvedHypotheses) > 0 || p.CoverageDeltaMS > 0 {
		return
	}
	p.Streak = last.Streak + 1
	switch p.Streak {
	case 2:
		p.ShadowAction = "change_source"
	case 4:
		p.ShadowAction = "replan"
	}
}
