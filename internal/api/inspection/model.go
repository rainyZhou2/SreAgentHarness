package inspection

import (
	"context"
	"encoding/json"
	"regexp"

	"go-sre-harness/internal/cognitive"
	"go-sre-harness/internal/domain"
	contracts "go-sre-harness/internal/store"
)

type model struct {
	Alias    string    `json:"alias"`
	Status   string    `json:"status"`
	Selected bool      `json:"selected"`
	Attempts []attempt `json:"attempts"`
	Context  *manifest `json:"context,omitempty"`
	Gap      string    `json:"gap,omitempty"`
}

type attempt struct {
	Number   int    `json:"attempt_no"`
	Endpoint string `json:"endpoint"`
	Model    string `json:"model"`
	Status   string `json:"status"`
	Usage    string `json:"usage"`
	Input    *int64 `json:"input_tokens,omitempty"`
	Output   *int64 `json:"output_tokens,omitempty"`
	Cost     *int64 `json:"cost_micros,omitempty"`
}

type manifest struct {
	Estimate       int64                            `json:"estimate"`
	Initial        int64                            `json:"initial,omitempty"`
	Window         int64                            `json:"window,omitempty"`
	MaxOutput      int64                            `json:"max_output,omitempty"`
	Template       string                           `json:"template,omitempty"`
	SectionTokens  map[string]int64                 `json:"section_tokens"`
	Epoch          int64                            `json:"epoch"`
	Before         int64                            `json:"compacted_before,omitempty"`
	DigestRemoved  bool                             `json:"digest_removed,omitempty"`
	Reductions     []string                         `json:"reductions,omitempty"`
	Retention      []cognitive.ObservationRetention `json:"retention,omitempty"`
	TruncatedSteps []int64                          `json:"truncated_steps,omitempty"`
	Evidence       []string                         `json:"evidence,omitempty"`
	Memory         []string                         `json:"memory,omitempty"`
	Removed        []string                         `json:"removed_memory,omitempty"`
	Skills         []string                         `json:"skills,omitempty"`
}

func refs(values []string) []string {
	out := make([]string, len(values))
	for i, v := range values {
		out[i] = fingerprint(v)
	}
	return out
}

var observationRef = regexp.MustCompile(`^obs:step[0-9]{1,18}(\.[1-9][0-9]?)?$`)

func projectManifest(m cognitive.PromptManifest) *manifest {
	out := &manifest{Estimate: m.TokenEstimate, Initial: m.InitialTokens, Window: m.ContextWindow, MaxOutput: m.MaxOutputTokens, Template: label(m.ChatTemplateVersion),
		Epoch: m.CompactionEpoch, Before: m.CompactedBefore, DigestRemoved: m.DigestRemoved, SectionTokens: map[string]int64{},
		Evidence: refs(m.EvidenceRefs), Memory: refs(m.MemoryRefs), Removed: refs(m.RemovedMemory), Skills: refs(m.Skills), TruncatedSteps: m.TruncatedSteps}
	for _, key := range []string{"A", "B", "C", "D"} {
		if n, ok := m.SectionTokens[key]; ok {
			out.SectionTokens[key] = n
		}
	}
	for _, code := range m.Reductions {
		switch code {
		case "historical_context", "catalog_descriptions", "read_excerpts":
			out.Reductions = append(out.Reductions, code)
		}
	}
	for _, item := range m.Retention {
		if !observationRef.MatchString(item.Ref) || item.Kept < 0 || item.Kept > item.Original {
			return nil
		}
		switch item.Reason {
		case "protected", "full", "observation_limit", "request_limit", "history_limit":
		default:
			return nil
		}
		out.Retention = append(out.Retention, item)
	}
	return out
}

func (r Reader) models(ctx context.Context, st domain.Step, requests []contracts.ModelRequestView, item *step) error {
	var decision domain.Decision
	if st.Kind == domain.StepReason && st.Status == domain.StepSucceeded {
		if err := json.Unmarshal(r.output(ctx, st), &decision); err != nil {
			item.Gaps = append(item.Gaps, "decision_unavailable")
			decision = domain.Decision{}
		}
	}
	for _, req := range requests {
		if len(req.Attempts) > 32 {
			return ErrLimit
		}
		route := model{Alias: label(req.ModelAlias), Status: label(req.Status), Attempts: []attempt{}}
		for _, a := range req.Attempts {
			usage := "UNKNOWN"
			if a.UsageState != nil && *a.UsageState != "" {
				usage = label(*a.UsageState)
			}
			route.Attempts = append(route.Attempts, attempt{a.AttemptNo, label(a.EndpointID), label(a.Model), label(a.Status), usage, a.InputTokens, a.OutputTokens, a.CostMicros})
		}
		selected := decision.ModelRequestID != "" && decision.ModelRequestID == req.ID
		var m cognitive.PromptManifest
		switch {
		case req.ManifestRef == "" || json.Unmarshal(r.read(ctx, st.TenantID, req.ManifestRef, ""), &m) != nil:
			route.Gap = "manifest_unavailable"
		case st.ContextSnapshotID == nil || *st.ContextSnapshotID == "" || m.ManifestVersion != 1 || m.ContextSnapshotID != *st.ContextSnapshotID || req.RequestHash == "" || req.RequestHash != m.RenderedRequestHash || req.ModelAlias != m.ModelAlias ||
			selected && (decision.ContextSnapshotID != m.ContextSnapshotID || decision.ManifestRef != req.ManifestRef || decision.RenderedRequestHash != req.RequestHash):
			route.Gap = "manifest_mismatch"
		default:
			route.Context = projectManifest(m)
			if route.Context == nil {
				route.Gap = "manifest_invalid"
			} else {
				route.Selected = selected
			}
		}
		item.Models = append(item.Models, route)
	}
	return nil
}
