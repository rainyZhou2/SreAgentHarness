package workbench

import (
	"context"
	"slices"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/work"
)

type decisionStep struct {
	decision Decision
	prompt   decisionPrompt
}

func (d Decision) steps(c Case) ([]decisionStep, error) {
	if c.Work == nil || len(d.Investigations) > 7 {
		return nil, invalid("live investigations require a work and at most eight turns")
	}
	stages := append(slices.Clone(d.Investigations), Investigation{Stage: d.Stage, At: d.At})
	if len(stages) > 1 {
		idx := slices.IndexFunc(c.Templates, func(t work.Template) bool { return t.ID == c.Work.Template })
		if idx < 0 || len(c.Templates[idx].Stages) < len(stages) {
			return nil, invalid("missing live investigation stages")
		}
		for j, turn := range stages {
			stage := c.Templates[idx].Stages[j]
			if stage.ID != turn.Stage || stage.Type != work.StageRun || (j > 0 && turn.At <= stages[j-1].At) {
				return nil, invalid("expected consecutive run stages with increasing evidence cutoffs")
			}
		}
	}
	var steps []decisionStep
	for j, turn := range stages {
		point := d
		point.At = turn.At
		req, err := point.prompt(c)
		if err != nil {
			return nil, err
		}
		if j > 0 {
			for i, e := range req.Evidence {
				req.Evidence[i].NewSincePrior = visibleAt(e.At, e.AvailableAt) > stages[j-1].At
			}
		}
		// Reject an oversized later turn before spending any model budget.
		if _, err := req.request(j == len(stages)-1); err != nil {
			return nil, err
		}
		point.Stage = turn.Stage
		steps = append(steps, decisionStep{point, req})
	}
	return steps, nil
}

type assessment struct {
	Stage  string         `json:"stage"`
	At     cpkit.Duration `json:"at"`
	Choice int            `json:"tentative_choice"`
	Reason string         `json:"unverified_opinion"`
}

func executeInvestigation(ctx context.Context, c Case, model string, steps []decisionStep, gen Generator) ([]ScriptedRun, []*Inference, error) {
	var history []assessment
	var runs []ScriptedRun
	var turns []*Inference
	start := c.Work.At
	for j, step := range steps {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		step.prompt.Prior = history
		d := step.decision
		run, info, err := d.run(ctx, model, c.Tenant, gen, step.prompt, j == len(steps)-1)
		if err != nil {
			return nil, nil, err
		}
		run.Duration = d.At - start
		start = d.At
		runs = append(runs, run)
		turns = append(turns, info)
		if info.Failure != "" {
			break
		}
		history = append(history, assessment{Stage: d.Stage, At: d.At, Choice: info.Choice, Reason: info.Reason})
	}
	return runs, turns, nil
}
