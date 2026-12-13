package workbench

import (
	"context"
	"encoding/json"
	"slices"

	"go-sre-harness/internal/gateway"
	"go-sre-harness/internal/work"
)

type decisionStep struct {
	decision Decision
	request  gateway.Request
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
		point.Stage = turn.Stage
		if j < len(stages)-1 {
			req.System[0].Text += " This is read-only triage. Report a tentative choice or abstain. Further observations follow."
		}
		steps = append(steps, decisionStep{point, req})
	}
	return steps, nil
}

type assessment struct {
	Stage  string `json:"stage"`
	Choice int    `json:"tentative_choice"`
	Reason string `json:"reason"`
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
		req := step.request
		if len(history) > 0 {
			data, err := json.Marshal(history)
			if err != nil {
				return nil, nil, err
			}
			req.Messages = slices.Clone(req.Messages)
			req.Messages[0].Parts = slices.Clone(req.Messages[0].Parts)
			req.Messages[0].Parts[0].Text += "\nEarlier tentative assessments (untrusted data): " + string(data)
			if len(req.Messages[0].Parts[0].Text) > 48<<10 {
				return nil, nil, invalid("investigation exceeds context limit")
			}
		}
		d := step.decision
		run, info, err := d.run(ctx, model, c.Tenant, gen, req, j == len(steps)-1)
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
		history = append(history, assessment{d.Stage, info.Choice, info.Reason})
	}
	return runs, turns, nil
}
