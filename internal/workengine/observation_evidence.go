package workengine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"go-sre-harness/internal/artifact"
	"go-sre-harness/internal/cognitive"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/evidence"
)

// Only the run's own committed tool steps can supply observation provenance.
// Model references select from those steps and never supply artifact paths.
func (k KernelRuns) citedObservations(ctx context.Context, run domain.Run, result []byte) ([]evidence.Record, error) {
	if run.WorkOwner == nil || len(result) == 0 {
		return nil, nil
	}
	env := evidence.ParseResult(run.ID, "", string(run.Status), result)
	refs := map[string]bool{}
	steps := map[string]bool{}
	for _, h := range env.Hypotheses {
		for _, side := range [][]string{h.Supports, h.Refutes} {
			for _, ref := range side {
				if len(ref) > 48 || !strings.HasPrefix(ref, "obs:step") || len(refs) >= evidence.MaxClaims {
					continue
				}
				refs[ref] = true
				base, _, _ := strings.Cut(ref, ".")
				steps[base] = true
			}
		}
	}
	if len(refs) == 0 {
		return nil, nil
	}
	committed, err := k.Server.Store.ListSteps(ctx, run.TenantID, run.ID)
	if err != nil {
		return nil, fmt.Errorf("list cited steps: %w", err)
	}
	var out []evidence.Record
	for _, s := range committed {
		if s.TenantID != run.TenantID || s.RunID != run.ID || s.Kind != domain.StepTool || s.Status != domain.StepSucceeded {
			continue
		}
		if s.OutputRef == nil || s.OutputHash == nil || s.UpdatedAt.IsZero() || !steps[cognitive.ObsRef(s.Seq)] {
			continue
		}
		data, err := k.Server.Artifacts.Get(ctx, run.TenantID, *s.OutputRef)
		if errors.Is(err, artifact.ErrNotFound) {
			// A purged observation remains an unresolved reference in the verdict.
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("read cited step %d: %w", s.Seq, err)
		}
		if artifact.Hash(data) != *s.OutputHash {
			continue
		}
		for _, o := range stepObservations(data) {
			ref := cognitive.ObsPartRef(s.Seq, o.Part)
			if !refs[ref] || o.StepSeq != s.Seq || o.Outcome != "ok" || o.Tool == "" ||
				len(o.Content) == 0 || string(o.Content) == "null" || len(o.Injection) > 0 {
				continue
			}
			switch o.TrustTag {
			case "T1", "T2", "T3":
			default:
				continue
			}
			// Equal results must not count as independent merely because different
			// agents or batch positions observed them.
			digest := artifact.Hash(o.Content)
			if o.Artifact != nil && o.Artifact.Hash != "" {
				digest = o.Artifact.Hash
			}
			out = append(out, evidence.Record{TenantID: run.TenantID, WorkID: run.WorkOwner.WorkID, RunID: run.ID,
				SourceType: evidence.SourceTool, SourceRef: "run:" + run.ID + "#" + ref, ArtifactRef: *s.OutputRef,
				CapturedAt: s.UpdatedAt, Summary: o.Tool, TrustTier: o.TrustTag, Kind: evidence.KindObservation,
				Relation: evidence.RelCorrelates, Quality: evidence.QualityValid, IndependenceGroup: cpkit.MustHash([]string{o.Tool, digest})})
		}
	}
	return out, nil
}

func stepObservations(raw []byte) []domain.Observation {
	var doc struct {
		domain.Observation
		Observations []domain.Observation `json:"observations"`
	}
	if json.Unmarshal(raw, &doc) != nil {
		return nil
	}
	if doc.Observations == nil {
		if doc.Part != 0 {
			return nil
		}
		return []domain.Observation{doc.Observation}
	}
	if doc.Tool != "" {
		return nil
	}
	for i := range doc.Observations {
		doc.Observations[i].Part = i + 1
	}
	return doc.Observations
}
