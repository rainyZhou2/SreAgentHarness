package orchestration

import (
	"context"
	"encoding/json"
	"errors"
	"slices"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
)

var errConflictingProposals = errors.New("conflicting action proposals")

type proposal struct {
	domain.ActionProposal
	RunID     string
	abstained bool
}

func (d *driver) proposal(ctx context.Context, stageID string, allowed []string) (proposal, bool, error) {
	var out proposal
	var conflict bool
	err := d.stageEvents(ctx, func(p stageCompletion) {
		if p.StageID != stageID {
			return
		}
		out = proposal{abstained: len(p.Proposed) == 0}
		conflict = false
		var firstDigest string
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
			digest := canonicalProposalDigest(item.ActionProposal)
			if out.Name == "" {
				out.ActionProposal = item.ActionProposal
				if i < len(p.ProposalRuns) {
					out.RunID = p.ProposalRuns[i]
				}
				firstDigest = digest
				continue
			}
			if digest != firstDigest {
				conflict = true
			}
		}
	})
	if err != nil {
		return proposal{}, false, err
	}
	if conflict {
		return proposal{}, false, errConflictingProposals
	}
	return out, out.Name != "", nil
}

func canonicalProposalDigest(p domain.ActionProposal) string {
	var args any
	if len(p.Args) > 0 {
		_ = json.Unmarshal(p.Args, &args)
	}
	return cpkit.MustHash(struct {
		Name   string `json:"name"`
		Target string `json:"target"`
		Args   any    `json:"args"`
	}{Name: p.Name, Target: p.Target, Args: args})
}
