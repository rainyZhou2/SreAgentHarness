package experience

import (
	"context"
	"encoding/json"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/mitigation"
)

type Observation struct {
	RunID     string             `json:"run_id"`
	Step      int64              `json:"step"`
	At        time.Time          `json:"at"`
	Hash      string             `json:"artifact_hash"`
	Tool      string             `json:"tool"`
	Service   string             `json:"service"`
	State     map[string]float64 `json:"state,omitempty"`
	GPUs      int                `json:"gpus,omitempty"`
	Diagnosis struct {
		Cause string `json:"cause,omitempty"`
	} `json:"diagnosis"`
	Plans []mitigation.Option `json:"plans,omitempty"`
	Proof struct {
		Level    string `json:"level,omitempty"`
		Revision uint64 `json:"graph_revision,string,omitempty"`
	} `json:"proof"`
}
type Steps interface {
	ListSteps(context.Context, string, string) ([]domain.Step, error)
}
type Artifacts interface {
	Get(context.Context, string, string) ([]byte, error)
}
type Reader struct {
	Steps     Steps
	Artifacts Artifacts
}

func (r Reader) Read(ctx context.Context, tenant, run string) ([]Observation, bool, error) {
	steps, err := r.Steps.ListSteps(ctx, tenant, run)
	if err != nil {
		return nil, false, err
	}
	var result []Observation
	partial := false
	budget := 32
	for _, s := range steps {
		if s.Kind != domain.StepTool || s.Status != domain.StepSucceeded || s.OutputRef == nil {
			continue
		}
		if budget == 0 {
			return result, true, nil
		}
		budget--
		if s.TenantID != tenant || s.RunID != run || s.OutputHash == nil {
			partial = true
			continue
		}
		raw, err := r.Artifacts.Get(ctx, tenant, *s.OutputRef)
		if err != nil || len(raw) > 1<<20 || cpkit.HashBytes(raw) != *s.OutputHash {
			partial = true
			continue
		}
		var data struct {
			domain.Observation
			Observations []domain.Observation `json:"observations"`
		}
		if json.Unmarshal(raw, &data) != nil {
			partial = true
			continue
		}
		if data.Tool != "" {
			data.Observations = []domain.Observation{data.Observation}
		}
		for _, o := range data.Observations {
			if o.Outcome != "ok" || o.Tool != "inference.diagnose" && o.Tool != "inference.trace" {
				continue
			}
			if len(o.Injection) > 0 || len(o.Content) > 128<<10 {
				partial = true
				continue
			}
			if o.Artifact != nil {
				if budget == 0 || o.Artifact.Bytes <= 0 || o.Artifact.Bytes > 128<<10 {
					partial = true
					continue
				}
				budget--
				full, err := r.Artifacts.Get(ctx, tenant, o.Artifact.Handle)
				if err != nil || len(full) != o.Artifact.Bytes || cpkit.HashBytes(full) != o.Artifact.Hash {
					partial = true
					continue
				}
				o.Content = full
			}
			var obs Observation
			if json.Unmarshal(o.Content, &obs) != nil || obs.Service == "" || len(obs.Plans) > 32 {
				partial = true
				continue
			}
			obs.RunID, obs.Step, obs.Hash, obs.Tool, obs.At = run, s.Seq, *s.OutputHash, o.Tool, s.UpdatedAt
			for j := range obs.Plans {
				obs.Plans[j].Args = nil
				if obs.Plans[j].Blocked != "" {
					obs.Plans[j].Blocked = "preflight blocked"
				}
			}
			if len(result) >= 64 {
				return result, true, nil
			}
			result = append(result, obs)
		}
	}
	return result, partial, nil
}
