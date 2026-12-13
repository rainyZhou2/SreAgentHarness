package orchestration

import (
	"context"
	"encoding/json"
	"slices"

	"go-sre-harness/internal/domain"
)

type proposal struct {
	domain.ActionProposal
	RunID string
}

func (d *driver) proposal(ctx context.Context, stageID string, allowed []string) (proposal, bool, error) {
	var out proposal
	err := d.stageEvents(ctx, func(p stageCompletion) {
		if p.StageID != stageID {
			return
		}
		out = proposal{}
		for i, raw := range p.Proposed {
			var item struct {
				domain.ActionProposal
				Action string `json:"action"`
				Tool   string `json:"tool"`
			}
			if json.Unmarshal(raw, &item) != nil {
				continue
			}
			item.Name = firstNonEmpty(item.Name, item.Action, item.Tool)
			if item.Action != "" && item.Action != item.Name || item.Tool != "" && item.Tool != item.Name {
				continue
			}
			if !slices.Contains(allowed, item.Name) {
				continue
			}
			out.ActionProposal = item.ActionProposal
			if i < len(p.ProposalRuns) {
				out.RunID = p.ProposalRuns[i]
			}
			return
		}
	})
	return out, out.Name != "", err
}
