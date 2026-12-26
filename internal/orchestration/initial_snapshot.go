package orchestration

import (
	"context"
	"fmt"
	"strings"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/envctx"
	"go-sre-harness/internal/evidence"
	"go-sre-harness/internal/work"
	"go-sre-harness/internal/world"
)

type pinnedSnapshot struct {
	SnapshotID   string
	EvidenceRefs []string
	PromptNote   string
	Partial      bool
}

func (o *Orchestrator) captureSnapshot(ctx context.Context, w *work.Work) pinnedSnapshot {
	var out pinnedSnapshot
	if len(w.Goal.SubjectRefs) == 0 {
		return out
	}
	now := o.now()
	hadValidEvidence := false
	if o.Store != nil {
		if existing, err := o.Store.ListEvidence(ctx, w.TenantID, w.ID, 50); err == nil {
			for _, rec := range existing {
				if rec.UsableAt(now) {
					hadValidEvidence = true
					break
				}
			}
		}
	}

	var gatherReport envctx.GatherReport
	if o.InitialGatherer != nil && w.RunsStarted == 0 {
		q := envctx.Query{
			TenantID: w.TenantID,
			Goal:     w.Goal.Intent,
			Services: w.Goal.SubjectRefs,
			Incident: w.ID,
			Labels:   w.Goal.Labels,
			Start:    now.Add(-15 * time.Minute),
			End:      now,
			Now:      now,
		}
		gatherReport = o.InitialGatherer.GatherWithReport(ctx, q)
		out.Partial = gatherReport.Partial
		if o.World != nil && len(gatherReport.Facts) > 0 && o.InitialGatherer.OnFacts == nil {
			EnvFactRecorder{Store: o.World.Store, Clock: o.Clock, Log: o.Log}.Record(ctx, q, gatherReport.Facts)
		}
	}

	if o.World != nil {
		snap, err := o.World.Snapshot(ctx, world.SnapshotRequest{
			TenantID: w.TenantID,
			Subjects: w.Goal.SubjectRefs,
			Depth:    1,
			MaxNodes: 100,
			Persist:  true,
		})
		if err != nil {
			o.log().Warn("pin world snapshot", "tenant", w.TenantID, "work_id", w.ID, "err", err)
		} else {
			out.SnapshotID = snap.ID
		}
	}

	if o.Store != nil {
		for _, fact := range gatherReport.Facts {
			ref := fact.Ref
			if ref == "" {
				ref = fmt.Sprintf("snapshot://%s/%s/%s", firstNonEmpty(out.SnapshotID, w.ID), fact.Provider, fact.Kind)
			}
			rec, _, err := o.Store.AddEvidence(ctx, evidence.Record{
				TenantID:          w.TenantID,
				WorkID:            w.ID,
				SourceType:        classifySnapshotSourceType(fact.Kind),
				SourceRef:         cpkit.Truncate(ref, 500),
				Summary:           fmt.Sprintf("[%s] %s (%s): %s", fact.Provider, fact.Subject, fact.Kind, fact.Summary),
				CapturedAt:        now,
				TrustTier:         firstNonEmpty(fact.Trust, "T2"),
				Kind:              evidence.KindObservation,
				Relation:          evidence.RelCorrelates,
				Quality:           evidence.QualityValid,
				IndependenceGroup: fmt.Sprintf("initial|%s|%s|%s", fact.Provider, fact.Kind, fact.Subject),
				SnapshotID:        out.SnapshotID,
			})
			if err == nil {
				out.EvidenceRefs = append(out.EvidenceRefs, "evidence:"+rec.ID)
			}
		}
		if len(gatherReport.TimedOut) > 0 || len(gatherReport.Failed) > 0 {
			gapParts := make([]string, 0, len(gatherReport.TimedOut)+len(gatherReport.Failed))
			for _, name := range gatherReport.TimedOut {
				gapParts = append(gapParts, name+":timeout")
			}
			for name, msg := range gatherReport.Failed {
				gapParts = append(gapParts, name+":"+cpkit.Truncate(msg, 80))
			}
			rec, _, err := o.Store.AddEvidence(ctx, evidence.Record{
				TenantID:   w.TenantID,
				WorkID:     w.ID,
				SourceType: evidence.SourceTool,
				SourceRef:  fmt.Sprintf("snapshot://%s/partial-gaps", firstNonEmpty(out.SnapshotID, w.ID)),
				Summary:    "initial snapshot partial gaps: " + strings.Join(gapParts, ", "),
				CapturedAt: now,
				TrustTier:  "T3",
				Kind:       evidence.KindObservation,
				Quality:    evidence.QualityPartial,
				SnapshotID: out.SnapshotID,
			})
			if err == nil {
				out.EvidenceRefs = append(out.EvidenceRefs, "evidence:"+rec.ID)
			}
		}
		if out.SnapshotID != "" && len(out.EvidenceRefs) == 0 {
			rec, _, err := o.Store.AddEvidence(ctx, evidence.Record{
				TenantID:   w.TenantID,
				WorkID:     w.ID,
				SourceType: evidence.SourceTopology,
				SourceRef:  "snapshot://" + out.SnapshotID,
				Summary:    fmt.Sprintf("pinned world snapshot %s for %s", out.SnapshotID, strings.Join(w.Goal.SubjectRefs, ", ")),
				CapturedAt: now,
				TrustTier:  "T2",
				Kind:       evidence.KindObservation,
				Relation:   evidence.RelCorrelates,
				Quality:    evidence.QualityValid,
				SnapshotID: out.SnapshotID,
			})
			if err == nil {
				out.EvidenceRefs = append(out.EvidenceRefs, "evidence:"+rec.ID)
			}
		}
	}

	if !hadValidEvidence && len(out.EvidenceRefs) > 0 && !w.CreatedAt.IsZero() && !now.Before(w.CreatedAt) {
		o.Metrics.observeFirstValidEvidence(string(w.Kind), now.Sub(w.CreatedAt))
	}
	if len(out.EvidenceRefs) > 0 {
		out.PromptNote = "Initial pinned snapshot evidence (shared with operator view): " + strings.Join(out.EvidenceRefs, ", ")
	}
	return out
}

func classifySnapshotSourceType(kind string) string {
	lower := strings.ToLower(kind)
	switch {
	case strings.Contains(lower, "metric"), strings.Contains(lower, "golden"), strings.Contains(lower, "latency"):
		return evidence.SourceMetric
	case strings.Contains(lower, "event"), strings.Contains(lower, "alert"):
		return evidence.SourceEvent
	case strings.Contains(lower, "change"), strings.Contains(lower, "deploy"), strings.Contains(lower, "release"):
		return evidence.SourceChange
	default:
		return evidence.SourceTopology
	}
}
