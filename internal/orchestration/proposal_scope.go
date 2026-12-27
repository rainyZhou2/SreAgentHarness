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
		TrialFailure *action.TrialFailure `json:"trial_failure,omitempty"`
		Action       string               `json:"action"`
		Target       string               `json:"target"`
		State        action.State         `json:"state"`
	}
	var prior []mitigation
	var invalid bool
	for _, r := range records {
		if r.Generation == generation-1 && slices.Contains(scope, r.TargetRef) {
			if r.State == action.StateRejected && r.Preflight != nil && r.Preflight.InvalidArguments {
				invalid = true
			}
			item := mitigation{Action: r.ActionName, Target: r.TargetRef, State: r.State}
			if r.State == action.StateRejected {
				for _, vote := range r.ApprovalLog {
					if vote.Decision == "reject" && vote.IntentHash == r.IntentHash && vote.ReviewDigest != "" && vote.TrialFailure != nil {
						item.TrialFailure = vote.TrialFailure
						break
					}
				}
			}
			prior = append(prior, item)
		}
	}
	if len(prior) == 0 {
		return ""
	}
	data, err := json.Marshal(prior)
	if err != nil {
		return ""
	}
	hint := ""
	if invalid {
		hint = "\nPreflight refused malformed proposal arguments. Inspect current options again. Copy the exact argument names and values from one authorized option or abstain. A field path in a change preview may differ from the input key."
	}
	return hint + "\nThis investigation was reopened. Check current impact and competing explanations before proposing another change. An applied change alone does not establish recovery. Prior actions follow.\n" + untrusted.Wrap("source=work.prior_actions trust=T4", string(data)).Text
}

func proposalSource(w *work.Work, stage int) bool {
	if stage <= 0 || stage >= len(w.Template.Stages) {
		return false
	}
	current := w.Template.Stages[stage]
	a := current.Action
	return current.Type == work.StageAction && a != nil && a.FromProposal != "" && len(a.Args) == 0 && a.FromProposal == w.Template.Stages[stage-1].ID
}

func rejectedBeforeDispatch(w *work.Work, r action.Record) bool {
	return proposalSource(w, w.Stage) && w.Template.Stages[w.Stage].ID == r.StageID &&
		r.State == action.StateRejected && r.Generation == w.Generation && r.RunID != "" &&
		r.CompensatesID == "" && !r.MayHaveDispatched && r.DispatchedAt == nil &&
		len(r.ApprovalLog) == 0 && r.Preflight != nil && !r.Preflight.Allowed
}

func canReassess(w *work.Work, r action.Record) bool {
	return w.Replans == 0 && rejectedBeforeDispatch(w, r) && r.Preflight.InvalidArguments &&
		w.Template.Stages[w.Stage].Action.ReassessInvalidProposal
}
