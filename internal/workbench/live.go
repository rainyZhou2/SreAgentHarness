package workbench

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/gateway"
	"go-sre-harness/internal/work"
)

type Investigation struct {
	Stage string         `json:"stage"`
	At    cpkit.Duration `json:"at"`
}

type Decision struct {
	Investigations []Investigation         `json:"investigations,omitempty"`
	Stage          string                  `json:"stage"`
	At             cpkit.Duration          `json:"at"`
	Options        []domain.ActionProposal `json:"options"`
}

type Inference struct {
	Stage          string         `json:"stage"`
	At             cpkit.Duration `json:"at"`
	Action         string         `json:"action,omitempty"`
	Request        string         `json:"request_id"`
	Model          string         `json:"resolved_model"`
	InputHash      string         `json:"input_hash"`
	ResponseHash   string         `json:"response_hash"`
	Usage          gateway.Usage  `json:"usage"`
	TTFT           time.Duration  `json:"ttft_ns"`
	Elapsed        time.Duration  `json:"elapsed_ns"`
	Choice         int            `json:"choice"`
	RejectedChoice int            `json:"rejected_choice,omitempty"`
	Reason         string         `json:"reason,omitempty"`
	Failure        string         `json:"failure,omitempty"`
}

type Generator interface {
	Generate(context.Context, gateway.Scope, gateway.Request, gateway.Sink) (gateway.Response, error)
}

func LoadDecision(path string) (Decision, error) {
	var d Decision
	f, err := os.Open(path)
	if err != nil {
		return d, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > 128<<10 {
		return d, invalid("invalid decision file")
	}
	dec := json.NewDecoder(f)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&d); err != nil {
		return d, err
	}
	if dec.Decode(new(any)) != io.EOF {
		return d, invalid("trailing decision data")
	}
	return d, nil
}

func (d Decision) prompt(c Case) (decisionPrompt, error) {
	var req decisionPrompt
	if c.Work == nil || d.Stage == "" || d.At <= c.Work.At || d.At >= c.Horizon || len(d.Options) == 0 || len(d.Options) > 16 {
		return req, invalid("invalid live decision stage, options or cutoff")
	}
	var actionSpec *work.ActionSpec
	for _, t := range c.Templates {
		if t.ID != c.Work.Template {
			continue
		}
		for _, s := range t.Stages {
			if s.Action != nil && s.Action.FromProposal == d.Stage {
				if actionSpec != nil {
					return req, invalid("ambiguous proposal stage")
				}
				actionSpec = s.Action
			}
		}
	}
	if actionSpec == nil {
		return req, invalid("decision requires a proposal stage")
	}
	req.Options = []decisionOption{{Name: "abstain"}}
	for i, p := range d.Options {
		b, err := json.Marshal(p)
		if err != nil {
			return req, err
		}
		if _, err := domain.ParseActionProposal(b); err != nil {
			return req, err
		}
		target, ok := actionSpec.ProposalTarget(p.Name, p.Target, c.Work.Goal.SubjectRefs)
		if !ok || !slices.Contains(c.Work.Goal.SubjectRefs, target) || !slices.ContainsFunc(c.Actions, func(a SimAction) bool { return a.Name == p.Name }) {
			return req, invalid("option %d not declared in scenario", i+1)
		}
		req.Options = append(req.Options, decisionOption{Choice: i + 1, Name: p.Name, Target: p.Target, Args: p.Args})
	}
	req.Incident, req.Goal, req.Subjects, req.At = c.Work.Title, c.Work.Goal.Intent, c.Work.Goal.SubjectRefs, d.At
	req.Metrics = seriesAtCutoff(c.Metrics, d.At)
	req.MetricGoals = req.visibleMetricGoals(c.Work.Goal.Success)
	for _, e := range c.Evidence {
		if visibleAt(e.At, e.AvailableAt) <= d.At {
			req.Evidence = append(req.Evidence, decisionEvidence{Evidence: e})
		}
	}
	return req, nil
}

func (r decisionRequest) decode(res gateway.Response) (int, string) {
	type answer struct {
		Choice json.RawMessage `json:"choice"`
		Reason string          `json:"reason"`
	}
	a, err := gateway.DecodeDecision[answer](res)
	if err != nil || len(a.Choice) == 0 || strings.TrimSpace(a.Reason) == "" {
		return -1, ""
	}
	if a.Choice[0] == '"' {
		var label string
		if json.Unmarshal(a.Choice, &label) != nil {
			return -1, ""
		}
		return slices.Index(r.labels, label), a.Reason
	}
	var choice *int
	if json.Unmarshal(a.Choice, &choice) != nil || choice == nil {
		return -1, ""
	}
	return *choice, a.Reason
}

func (d Decision) run(ctx context.Context, model string, tenant string, gen Generator, prompt decisionPrompt, final bool) (ScriptedRun, *Inference, error) {
	req, err := prompt.request(final)
	if err != nil {
		return ScriptedRun{}, nil, err
	}
	info := &Inference{Stage: d.Stage, At: d.At, InputHash: cpkit.MustHash(req.Request)}
	req.ModelAlias = model
	run := ScriptedRun{Stage: d.Stage, Duration: d.At}
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	start := time.Now()
	res, err := gen.Generate(ctx, gateway.Scope{TenantID: tenant, RunID: cpkit.NewID(), StepID: cpkit.NewID(), StepAttemptID: cpkit.NewID(), Environment: "workbench"}, req.Request, nil)
	info.Elapsed = time.Since(start)
	if err != nil {
		if ctx.Err() != nil && ctx.Err() != context.DeadlineExceeded {
			return run, nil, ctx.Err()
		}
		info.Failure = "provider request failed"
		if ge, ok := gateway.AsError(err); ok {
			info.Failure = string(ge.Code)
		}
	} else {
		info.Model, info.Request, info.Usage, info.TTFT = res.ResolvedModel, res.ModelRequestID, res.Usage, res.TTFT
		info.ResponseHash = cpkit.HashBytes([]byte(res.Text))
		choice, reason := req.decode(res)
		if choice < 0 || choice > len(d.Options) {
			info.Failure = "invalid model decision"
		} else if choice > 0 && len(prompt.Metrics) == 0 && len(prompt.Evidence) == 0 {
			info.RejectedChoice, info.Failure = choice, "action without observations"
		} else if final && choice > 0 && prompt.scalingLabels() != nil {
			if !prompt.visibleBreach(ctx, tenant, d.Options[choice-1].Target) {
				info.RejectedChoice, info.Failure = choice, "scaling proposal without an observed metric breach"
			} else if !req.queues.above[choice] {
				info.RejectedChoice, info.Failure = choice, "selected queue lacks an observed limit breach"
			}
		}
		if info.Failure == "" {
			info.Choice, info.Reason = choice, cpkit.Truncate(reason, 1000)
			result := map[string]any{"answer": info.Reason, "loop": map[string]float64{"cost_usd": float64(res.CostMicros) / 1e6}}
			if final && info.Choice != 0 {
				info.Action = d.Options[info.Choice-1].Name
				result["proposed_action"] = d.Options[info.Choice-1]
			}
			run.Result, err = json.Marshal(result)
			return run, info, err
		}
	}
	run.Status, run.FailureReason = "failed", info.Failure
	return run, info, nil
}

func (r *Runner) CompareLive(ctx context.Context, c Case, vs []Variant, d Decision, gen Generator) (Experiment, error) {
	if gen == nil || len(vs) < 2 || len(vs) > 16 {
		return Experiment{}, invalid("expected 2 to 16 live variants")
	}
	steps, err := d.steps(c)
	if err != nil {
		return Experiment{}, err
	}
	seen := map[string]bool{}
	for _, v := range vs {
		if v.Runs != nil || len(v.Faults) > 0 || strings.TrimSpace(v.Model) == "" || len(v.Model) > 256 || strings.TrimSpace(v.Name) == "" || len(v.Name) > 128 || seen[v.Name] {
			return Experiment{}, invalid("live variants require a unique name, model and no scripted overrides")
		}
		seen[v.Name] = true
	}
	prepared := slices.Clone(vs)
	results := make([][]*Inference, len(vs))
	for i, v := range vs {
		runs, history, err := executeInvestigation(ctx, c, v.Model, steps, gen)
		if err != nil {
			return Experiment{}, fmt.Errorf("variant %q: %w", v.Name, err)
		}
		prepared[i].Runs = runs
		results[i] = history
	}
	report, err := r.Compare(ctx, c, prepared)
	if err != nil {
		return Experiment{}, err
	}
	for j, history := range results {
		t := &report.Trials[j]
		info := history[len(history)-1]
		if len(steps) > 1 {
			t.Turns = history
		}
		t.Inference = info
		if info.Failure != "" {
			t.Regressions = append(t.Regressions, info.Failure)
			report.Passed = false
		}
	}
	return report, nil
}
