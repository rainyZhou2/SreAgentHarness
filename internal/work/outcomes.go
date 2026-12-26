package work

import "go-sre-harness/internal/outcome"

// SuccessSpec resolves the final acceptance contract, independent of intermediate stages.
func (w Work) SuccessSpec() *outcome.Spec {
	spec := w.Goal.Success
	if spec == nil && len(w.Template.Stages) > 0 {
		last := w.Template.Stages[len(w.Template.Stages)-1]
		if last.Type == StageVerify && last.Verify != nil {
			spec = last.Verify.Spec
		}
	}
	return spec
}

// MachineSuccess excludes human confirmation from service recovery claims.
func (w Work) MachineSuccess() bool {
	spec := w.SuccessSpec()
	return spec != nil && checkMachineObjectives(*spec) == nil
}

// CurrentOutcomes keeps the ledger's newest-first ordering. Invalid observations
// break continuity: never look through a corrupt result to an earlier success.
func (w Work) CurrentOutcomes(history []outcome.Evaluation) []outcome.Evaluation {
	spec := w.SuccessSpec()
	hash := "human"
	if spec != nil {
		hash = spec.Hash()
	}
	var current []outcome.Evaluation
	for _, ev := range history {
		if ev.TenantID != w.TenantID || ev.WorkID != w.ID || ev.Generation != w.Generation || ev.SpecHash != hash {
			continue
		}
		// SQL Work timestamps use microseconds, outcome JSON retains nanoseconds.
		if !ev.Verdict.Valid() || !ev.RawVerdict.Valid() || ev.EvaluatedAt.IsZero() || ev.EvaluatedAt.Before(w.CreatedAt) ||
			(ev.SatisfiedSince != nil && (ev.SatisfiedSince.IsZero() || ev.SatisfiedSince.After(ev.EvaluatedAt))) ||
			(w.ClosedAt != nil && ev.EvaluatedAt.UnixMicro() > w.ClosedAt.UnixMicro()) {
			break
		}
		if spec != nil {
			if ev.ValidateSpec(*spec) != nil {
				break
			}
		} else if len(ev.Objectives) != 1 || ev.Objectives[0].Kind != outcome.KindHuman || ev.Objectives[0].Verdict != ev.Verdict || ev.RawVerdict != ev.Verdict {
			break
		}
		current = append(current, ev)
	}
	return current
}
