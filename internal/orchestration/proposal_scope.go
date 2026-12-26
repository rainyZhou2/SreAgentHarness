package orchestration

import (
	"encoding/json"
	"slices"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/untrusted"
	"go-sre-harness/internal/work"
)

func proposalScope(tpl work.Template, source string, scope []string) string {
	options := map[string][]string{}
	for _, stage := range tpl.Stages {
		a := stage.Action
		if a == nil || a.FromProposal != source {
			continue
		}
		for _, name := range a.Allowed {
			binding := a.TargetByAction[name]
			for _, target := range binding.Candidates {
				if _, ok := a.ProposalTarget(name, target, scope); ok {
					options[name] = append(options[name], target)
				}
			}
		}
	}
	if len(options) == 0 {
		return ""
	}
	data, err := json.Marshal(options)
	if err != nil {
		return ""
	}
	return "\nProposals must name an explicit target for the matching action. The candidate list provides scope only. Approval and policy still apply.\n" + untrusted.Wrap("source=work.action_scope trust=T4", string(data)).Text
}

func priorMitigations(generation int, records []action.Record, scope []string) string {
	type mitigation struct {
		Action string       `json:"action"`
		Target string       `json:"target"`
		State  action.State `json:"state"`
	}
	var prior []mitigation
	for _, r := range records {
		if r.Generation == generation-1 && slices.Contains(scope, r.TargetRef) {
			prior = append(prior, mitigation{r.ActionName, r.TargetRef, r.State})
		}
	}
	if len(prior) == 0 {
		return ""
	}
	data, err := json.Marshal(prior)
	if err != nil {
		return ""
	}
	return "\nThis investigation was reopened. Check current impact and competing explanations before proposing another change. An applied change alone does not establish recovery. Prior actions follow.\n" + untrusted.Wrap("source=work.prior_actions trust=T4", string(data)).Text
}
