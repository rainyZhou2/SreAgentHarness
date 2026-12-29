package cognitive

import (
	"errors"
	"fmt"
	"slices"

	gw "go-sre-harness/internal/gateway"
)

var ErrContextHandoff = errors.New("protected context exceeds the input budget, human handoff required")

func (l *LLM) prepare(in ReasoningInput, scope gw.Scope) (gw.Request, PromptManifest, error) {
	var reductions []string
	var initial int64
	var removed []string
	var digestRemoved bool
	for pass := 0; ; pass++ {
		req, man := l.Assembler.Build(in, l.Alias)
		man.TokenEstimate = gw.EstimateTokens(req)
		if pass == 0 {
			initial = man.TokenEstimate
		}
		ep, err := l.Gateway.Resolve(req, scope)
		ge, classified := gw.AsError(err)
		over := classified && ge.Code == gw.ErrContextWindowExceeded
		if n := in.FlowNode; n != nil && n.MaxInputTokens > 0 && man.TokenEstimate > int64(n.MaxInputTokens) {
			over = true
		}
		if a, ok := l.Assembler.(interface{ InputLimit() int64 }); ok && a.InputLimit() > 0 && man.TokenEstimate > a.InputLimit() {
			over = true
		}
		if !over {
			man.Reductions = reductions
			man.InitialTokens, man.MaxOutputTokens = initial, req.MaxOutputTokens
			man.RemovedMemory, man.DigestRemoved = removed, digestRemoved
			if err == nil {
				man.ChatTemplateVersion, man.ContextWindow = ep.ChatTemplateVersion, ep.ContextWindow
			}
			return req, man, nil
		}
		switch pass {
		case 0:
			digestRemoved = in.ConversationDigest != ""
			removed = slices.Clone(man.MemoryRefs)
			in.ConversationDigest = ""
			in.Memories = nil
			reductions = append(reductions, "historical_context")
		case 1:
			in.MoreTools = slices.Clone(in.MoreTools)
			for i := range in.MoreTools {
				in.MoreTools[i].Summary = ""
			}
			in.CapabilityMap = nil
			in.observationLimit = 512
			reductions = append(reductions, "catalog_descriptions", "read_excerpts")
		default:
			return gw.Request{}, PromptManifest{}, fmt.Errorf("%w (estimated input %d tokens)", ErrContextHandoff, man.TokenEstimate)
		}
	}
}

func (a Assembler) InputLimit() int64 { return a.MaxContextTokens }
