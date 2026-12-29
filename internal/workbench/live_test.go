package workbench

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/gateway"
	"go-sre-harness/internal/outcome"
)

func ttftDecisionFixture(t *testing.T) (Case, Decision) {
	t.Helper()
	cases, err := LoadCases("../../bench/scenarios/ttft-multi-turn.json")
	if err != nil {
		t.Fatal(err)
	}
	d, err := LoadDecision("../../bench/variants/ttft-multi-turn.json")
	if err != nil {
		t.Fatal(err)
	}
	return cases[0], d
}

func TestLiveDecisionMetricGoalsAtCutoff(t *testing.T) {
	c, d := ttftDecisionFixture(t)
	spec := c.Work.Goal.Success
	spec.AllOf[0].ID = "private-id"
	spec.AllOf[0].Description = "private-description"
	spec.AllOf[0].Metric.Experiment = "private-experiment"
	spec.AllOf[0].TargetRef = c.Work.Goal.SubjectRefs[0]
	spec.AllOf[0].MinSamples = 4
	spec.AllOf[0].Freshness = cpkit.Duration(time.Minute)
	hidden := outcome.Objective{Kind: outcome.KindMetric, Metric: &outcome.MetricExpr{Source: "inference", Query: "private-query"}}
	spec.AllOf = append(spec.AllOf, hidden)
	spec.AnyOf = []outcome.Objective{{Kind: outcome.KindMetric, Metric: &outcome.MetricExpr{Source: "inference", Query: "tpot_p95", Operator: outcome.OpGT, Threshold: 0.01}, Optional: true}}
	future := d.At + 1
	c.Metrics = append(c.Metrics, Series{Source: "inference", Query: "private-query", Points: []Point{{At: 0, AvailableAt: &future}, {At: future}}})
	c.Evidence = append(c.Evidence, Evidence{At: 0, AvailableAt: &future, Summary: "private-summary"})
	c.Work.Goal.Shadow = &outcome.Spec{AllOf: []outcome.Objective{{Kind: outcome.KindMetric, Metric: &outcome.MetricExpr{Source: "inference", Query: "ttft_p95", Threshold: 0.00789}}}}
	req, err := d.prompt(c)
	if err != nil {
		t.Fatal(err)
	}
	rendered, err := req.request(true)
	if err != nil {
		t.Fatal(err)
	}
	raw := rendered.Messages[0].Parts[0].Text
	for _, leak := range []string{"private-", "0.00789", "ml-platform-oncall", "0.34", "forbidden"} {
		if strings.Contains(raw, leak) {
			t.Fatalf("leaked %q in %s", leak, raw)
		}
	}
	var in struct {
		At    cpkit.Duration `json:"as_of"`
		Goals []struct {
			outcome.MetricExpr
			Target     string         `json:"target,omitempty"`
			Window     cpkit.Duration `json:"window,omitempty"`
			Freshness  cpkit.Duration `json:"freshness,omitempty"`
			MinSamples int            `json:"min_samples,omitempty"`
			Optional   bool           `json:"optional,omitempty"`
			AnyOf      bool           `json:"any_of,omitempty"`
		} `json:"metric_goals"`
	}
	if err := json.Unmarshal([]byte(raw), &in); err != nil {
		t.Fatal(err)
	}
	if in.At != d.At || len(in.Goals) != 4 {
		t.Fatalf("lost cutoff or objectives: %+v", in)
	}
	first := in.Goals[0]
	if first.Target != c.Work.Goal.SubjectRefs[0] || first.Source != "inference" || first.Query != "ttft_p95" || first.Aggregate != "max" || first.Operator != "<" || first.Threshold != 0.5 || first.MinSamples != 4 || first.Freshness != cpkit.Duration(time.Minute) || first.Window != d.At || first.Optional || first.AnyOf {
		t.Errorf("changed metric contract %+v", first)
	}
	if !in.Goals[3].AnyOf || !in.Goals[3].Optional || in.Goals[3].Threshold != 0.01 {
		t.Errorf("lost disjunction %+v", in.Goals)
	}
}

func TestLiveDecisionPriorAssessmentSeparatedFromEvidence(t *testing.T) {
	c, d := ttftDecisionFixture(t)
	c.Metrics = c.Metrics[:1]
	steps, err := d.steps(c)
	if err != nil {
		t.Fatal(err)
	}
	g := &recordingGenerator{}
	_, turns, err := executeInvestigation(t.Context(), c, "one", steps, g)
	if err != nil || len(turns) != 2 || turns[0].Action != "" || turns[0].Choice == 0 {
		t.Fatalf("bad triage %+v: %v", turns, err)
	}
	for i, wire := range g.inputs {
		var req gateway.Request
		if err := json.Unmarshal([]byte(wire), &req); err != nil {
			t.Fatal(err)
		}
		var in struct {
			Prior    []assessment `json:"prior_assessments"`
			Evidence []Evidence   `json:"evidence"`
		}
		raw := req.Messages[0].Parts[0].Text
		if err := json.Unmarshal([]byte(raw), &in); err != nil {
			t.Fatalf("turn %d must have one structured input: %v", i, err)
		}
		if len(in.Prior) != i || len(in.Evidence) != 2*i {
			t.Fatalf("mixing history and evidence %+v", in)
		}
		if i == 1 && (in.Prior[0].Reason != turns[0].Reason || in.Prior[0].Choice != turns[0].Choice || strings.Index(raw, "prior_assessments") > strings.Index(raw, "prefill queue 42")) {
			t.Fatal("stale assessment after new evidence")
		}
	}
}

func TestLiveDecisionListsAbstentionAndKeepsActionIdentifiers(t *testing.T) {
	c, d := ttftDecisionFixture(t)
	for range 2 {
		req, err := d.prompt(c)
		if err != nil {
			t.Fatal(err)
		}
		var in struct {
			Options []struct {
				Choice int             `json:"choice"`
				Name   string          `json:"name"`
				Target string          `json:"target"`
				Args   json.RawMessage `json:"args"`
			} `json:"options"`
		}
		rendered, err := req.request(true)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal([]byte(rendered.Messages[0].Parts[0].Text), &in); err != nil {
			t.Fatal(err)
		}
		if len(in.Options) != 3 || in.Options[0].Choice != 0 || in.Options[0].Name != "abstain" || in.Options[0].Target != "" || in.Options[0].Args != nil {
			t.Fatalf("abstention unavailable: %+v", in.Options)
		}
		for j, p := range d.Options {
			o := in.Options[j+1]
			if o.Choice != j+1 || o.Name != p.Name || o.Target != p.Target || string(o.Args) != string(p.Args) {
				t.Errorf("option changed %+v vs %+v", o, p)
			}
		}
		d.Options[0], d.Options[1] = d.Options[1], d.Options[0]
	}
}

func TestLiveDecisionGoalTargetIsolation(t *testing.T) {
	c, d := ttftDecisionFixture(t)
	c.Work.Goal.Success.AllOf[0].TargetRef = "deployment://different/subject"
	c.Metrics[1].Target = "deployment://prod/llama"
	c.Work.Goal.Success.AllOf[1].TargetRef = "deployment://different/subject"
	prompt, err := d.prompt(c)
	if err != nil {
		t.Fatal(err)
	}
	if len(prompt.MetricGoals) != 1 || prompt.MetricGoals[0].Query != "hourly_cost_usd" {
		t.Fatalf("cross-target goals in prompt %+v", prompt.MetricGoals)
	}
}

func TestLiveDecisionCombinedHistoryLimit(t *testing.T) {
	c, d := ttftDecisionFixture(t)
	prompt, err := d.prompt(c)
	if err != nil {
		t.Fatal(err)
	}
	prompt.Evidence[0].Summary = strings.Repeat("x", 44<<10)
	if _, err := prompt.request(true); err != nil {
		t.Fatal(err)
	}
	for range 7 {
		prompt.Prior = append(prompt.Prior, assessment{Stage: "prior", Reason: strings.Repeat("y", 1000)})
	}
	if _, err := prompt.request(true); err == nil {
		t.Fatal("oversized history escaped input bound")
	}
}

func TestLiveDecisionRejectsOversizedFinalBeforeTriage(t *testing.T) {
	c, d := ttftDecisionFixture(t)
	c.Evidence[0].Summary = strings.Repeat("x", 48<<10)
	if _, err := d.steps(c); err == nil {
		t.Fatal("oversized final evidence must fail preflight")
	}
}

func TestLiveDecisionLegacyWithoutMetricGoals(t *testing.T) {
	c, d := blindWork(1)
	c.Work.Goal.Success = nil
	prompt, err := d.prompt(c)
	if err != nil {
		t.Fatal(err)
	}
	if len(prompt.MetricGoals) != 0 || len(prompt.Metrics) != 1 || len(prompt.Options) != 2 {
		t.Fatalf("unexpected legacy prompt %+v", prompt)
	}
	_, info, err := d.run(t.Context(), "model", c.Tenant, httpBaseline{}, prompt, true)
	if err != nil || info.Failure != "" || info.Action != blindAction {
		t.Fatalf("legacy proposal rejected %+v %v", info, err)
	}
}

func TestLiveDecisionDistinguishesLaterEvidenceFromOpinion(t *testing.T) {
	c, d := ttftDecisionFixture(t)
	c.Metrics = c.Metrics[:1]
	c.Evidence[0].At = 0
	arrived := cpkit.Duration(time.Minute)
	c.Evidence[0].AvailableAt = &arrived
	c.Evidence = append(c.Evidence, Evidence{At: 0, Summary: "older context"})
	steps, err := d.steps(c)
	if err != nil {
		t.Fatal(err)
	}
	g := &recordingGenerator{}
	_, history, err := executeInvestigation(t.Context(), c, "model", steps, g)
	if err != nil || len(history) != 2 {
		t.Fatalf("history %+v %v", history, err)
	}
	var req gateway.Request
	if err := json.Unmarshal([]byte(g.inputs[1]), &req); err != nil {
		t.Fatal(err)
	}
	var in struct {
		History []struct {
			At      cpkit.Duration `json:"at"`
			Choice  int            `json:"tentative_choice"`
			Opinion string         `json:"unverified_opinion"`
		} `json:"prior_assessments"`
		Evidence []struct {
			Evidence
			New bool `json:"new_since_prior"`
		} `json:"evidence"`
	}
	if err := json.Unmarshal([]byte(req.Messages[0].Parts[0].Text), &in); err != nil {
		t.Fatal(err)
	}
	if len(in.History) != 1 || in.History[0].At != history[0].At || in.History[0].Opinion != history[0].Reason || in.History[0].Choice != history[0].Choice {
		t.Fatalf("lost prior assessment %+v", in.History)
	}
	if len(in.Evidence) != 3 || !in.Evidence[0].New || !in.Evidence[1].New || in.Evidence[2].New || in.Evidence[2].Summary != "older context" {
		t.Fatalf("lost evidence delta %+v", in.Evidence)
	}
}
