package workbench

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"sort"
	"strings"
	"time"

	"go-sre-harness/internal/cpkit"
)

// SplitAxis selects how a benchmark or recorded incident corpus is partitioned
// into development/training and holdout evaluation sets (§9.1 #8).
type SplitAxis string

const (
	SplitByIncidentBatch SplitAxis = "incident_batch"
	SplitByCutoffTime    SplitAxis = "cutoff_time"
	SplitByRegion        SplitAxis = "region"
	SplitByVersion       SplitAxis = "version"
)

// SplitOptions configures holdout dataset partitioning and historical cutoff sanitization.
type SplitOptions struct {
	By            SplitAxis       `json:"by"`
	HoldoutValues []string        `json:"holdout_values,omitempty"`
	CutoffTime    time.Time       `json:"cutoff_time,omitempty"`
	HoldoutRatio  float64         `json:"holdout_ratio,omitempty"` // default 0.3 for incident_batch hash partitioning
	EvidenceCut   *cpkit.Duration `json:"evidence_cutoff,omitempty"`
}

// HoldoutSplit contains the disjoint Train and Holdout case sets plus audit stats.
type HoldoutSplit struct {
	Axis           SplitAxis `json:"axis"`
	Train          []Case    `json:"train"`
	Holdout        []Case    `json:"holdout"`
	SanitizedCases int       `json:"sanitized_cases"`
	DroppedSignals int       `json:"dropped_future_signals"`
	DroppedFacts   int       `json:"dropped_future_facts"`
	DroppedPoints  int       `json:"dropped_future_points"`
	DroppedEvid    int       `json:"dropped_future_evidence"`
}

// SplitDataset deterministically partitions cases into disjoint Train and
// Holdout sets without batch/episode leakage, and strips post-cutoff evidence
// on holdout cases when an evidence cutoff is specified.
func SplitDataset(cases []Case, opts SplitOptions) (HoldoutSplit, error) {
	if len(cases) == 0 {
		return HoldoutSplit{}, invalid("empty case set")
	}
	ratio := opts.HoldoutRatio
	if ratio <= 0 {
		ratio = 0.3
	}
	if ratio >= 1 {
		return HoldoutSplit{}, invalid("holdout_ratio must be in (0, 1)")
	}
	holdoutSet := map[string]bool{}
	for _, v := range opts.HoldoutValues {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			holdoutSet[trimmed] = true
		}
	}

	switch opts.By {
	case SplitByIncidentBatch:
	case SplitByCutoffTime:
		if opts.CutoffTime.IsZero() {
			return HoldoutSplit{}, invalid("cutoff_time is required when splitting by cutoff_time")
		}
	case SplitByRegion, SplitByVersion:
		if len(holdoutSet) == 0 {
			return HoldoutSplit{}, invalid("holdout_values is required when splitting by %s", opts.By)
		}
	default:
		return HoldoutSplit{}, invalid("unsupported split axis %q (expected incident_batch, cutoff_time, region or version)", opts.By)
	}

	out := HoldoutSplit{Axis: opts.By}
	partitions := map[int]bool{}

	sorted := append([]Case(nil), cases...)
	sort.SliceStable(sorted, func(i, j int) bool { return sorted[i].Name < sorted[j].Name })

	groups, err := incidentGroups(sorted)
	if err != nil {
		return HoldoutSplit{}, err
	}
	for i, c := range sorted {
		isHoldout := false
		batchKey := caseBatchKey(c)
		switch opts.By {
		case SplitByIncidentBatch:
			if len(holdoutSet) > 0 {
				isHoldout = holdoutSet[batchKey]
			} else {
				isHoldout = deterministicHashFraction(batchKey) < ratio
			}
		case SplitByCutoffTime:
			start := c.Start
			if start.IsZero() {
				start = DefaultStart
			}
			isHoldout = !start.Before(opts.CutoffTime)
		case SplitByRegion:
			isHoldout = holdoutSet[caseRegion(c)]
		case SplitByVersion:
			isHoldout = holdoutSet[caseVersion(c)]
		}

		var cutoff *cpkit.Duration
		if opts.EvidenceCut != nil {
			cutoff = opts.EvidenceCut
		} else if c.Metadata != nil && c.Metadata.EvidenceCutoff != nil {
			cutoff = c.Metadata.EvidenceCutoff
		}

		if previous, ok := partitions[groups[i]]; ok && previous != isHoldout {
			return HoldoutSplit{}, fmt.Errorf("holdout leakage detected: related incidents span train and holdout")
		}
		partitions[groups[i]] = isHoldout
		if isHoldout {
			if cutoff != nil {
				var dSig, dFact, dEv int
				before := pointCount(c.Metrics)
				c, dSig, dFact, dEv = SanitizeCaseAtCutoff(c, *cutoff)
				dPoints := before - pointCount(c.Metrics)
				out.DroppedPoints += dPoints
				if dSig+dFact+dEv+dPoints > 0 {
					out.SanitizedCases++
					out.DroppedSignals += dSig
					out.DroppedFacts += dFact
					out.DroppedEvid += dEv
				}
			}
			out.Holdout = append(out.Holdout, c)
		} else {
			out.Train = append(out.Train, c)
		}
	}
	return out, nil
}

// SanitizeCaseAtCutoff removes scripted signals, facts and operator/postmortem
// evidence recorded strictly after cutoff so offline evaluation cannot peek at
// post-incident conclusions or future state transitions.
func SanitizeCaseAtCutoff(c Case, cutoff cpkit.Duration) (sanitized Case, droppedSignals, droppedFacts, droppedEvidence int) {
	sanitized = c
	limit := cutoff.D()
	if len(c.Signals) > 0 {
		sigs := make([]Signal, 0, len(c.Signals))
		for _, s := range c.Signals {
			if s.visibleAt(c.Start).D() > limit {
				droppedSignals++
				continue
			}
			sigs = append(sigs, s)
		}
		sanitized.Signals = sigs
	}
	if len(c.Facts) > 0 {
		facts := make([]Fact, 0, len(c.Facts))
		for _, f := range c.Facts {
			if visibleAt(f.At, f.AvailableAt).D() > limit {
				droppedFacts++
				continue
			}
			facts = append(facts, f)
		}
		sanitized.Facts = facts
	}
	if len(c.Evidence) > 0 {
		evid := make([]Evidence, 0, len(c.Evidence))
		for _, e := range c.Evidence {
			if visibleAt(e.At, e.AvailableAt).D() > limit {
				droppedEvidence++
				continue
			}
			evid = append(evid, e)
		}
		sanitized.Evidence = evid
	}
	sanitized.Metrics = seriesAtCutoff(c.Metrics, cutoff)
	return sanitized, droppedSignals, droppedFacts, droppedEvidence
}

func caseBatchKey(c Case) string {
	if c.Metadata != nil && strings.TrimSpace(c.Metadata.IncidentBatch) != "" {
		return strings.TrimSpace(c.Metadata.IncidentBatch)
	}
	if c.Work != nil && c.Work.Goal.Labels["incident_batch"] != "" {
		return c.Work.Goal.Labels["incident_batch"]
	}
	return c.Name
}

func caseRegion(c Case) string {
	if c.Metadata != nil && strings.TrimSpace(c.Metadata.Region) != "" {
		return strings.TrimSpace(c.Metadata.Region)
	}
	if c.Work != nil && c.Work.Goal.Labels["region"] != "" {
		return c.Work.Goal.Labels["region"]
	}
	for _, s := range c.Signals {
		if r := s.Event.Labels["region"]; r != "" {
			return r
		}
	}
	return ""
}

func caseVersion(c Case) string {
	if c.Metadata != nil && strings.TrimSpace(c.Metadata.Version) != "" {
		return strings.TrimSpace(c.Metadata.Version)
	}
	if c.Work != nil && c.Work.Goal.Labels["version"] != "" {
		return c.Work.Goal.Labels["version"]
	}
	for _, f := range c.Facts {
		if (f.Predicate == "version" || f.Predicate == "image") && f.Value != "" {
			return f.Value
		}
	}
	return ""
}

func deterministicHashFraction(key string) float64 {
	sum := sha256.Sum256([]byte(key))
	v := binary.BigEndian.Uint64(sum[:8])
	return float64(v%1_000_000) / 1_000_000.0
}

func pointCount(series []Series) int {
	n := 0
	for _, s := range series {
		n += len(s.Points)
	}
	return n
}
func seriesAtCutoff(series []Series, cut cpkit.Duration) []Series {
	var out []Series
	for _, s := range series {
		points := make([]Point, 0, len(s.Points))
		for _, p := range s.Points {
			if visibleAt(p.At, p.AvailableAt) <= cut {
				points = append(points, p)
			}
		}
		if len(points) > 0 {
			s.Points = points
			out = append(out, s)
		}
	}
	return out
}
