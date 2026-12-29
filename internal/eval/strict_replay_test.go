package eval

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"go-sre-harness/internal/cognitive"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/reasoning"
	"go-sre-harness/internal/tools"
)

type replayReader struct{}

func (replayReader) Descriptor() tools.Descriptor {
	return tools.Descriptor{Name: "observe", Version: "1", Risk: domain.RiskR0, TargetArg: "service"}
}
func (replayReader) Invoke(context.Context, string, json.RawMessage) (json.RawMessage, error) {
	panic("live tool invocation in replay")
}

func query(args string) domain.Decision {
	return domain.Decision{Kind: domain.DecisionTool, Tool: &domain.ToolCall{Name: "observe", Args: json.RawMessage(args)}}
}

func TestReplayPreservesTraceOnEveryExit(t *testing.T) {
	for _, tc := range []struct {
		name      string
		decision  domain.Decision
		err       error
		completed bool
		steps     int
	}{
		{"final", domain.Decision{Kind: domain.DecisionFinal, Answer: "done"}, nil, true, 1},
		{"decision failed", domain.Decision{}, errors.New("invalid output"), false, 0},
		{"budget exhausted", query("{}"), nil, false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rp := Replayer{Registry: tools.NewRegistry(replayReader{}), MaxSteps: 1}
			r := rp.Replay(t.Context(), &cognitive.Scripted{Fn: func(cognitive.ReasoningInput) (domain.Decision, error) { return tc.decision, tc.err }}, Case{Key: "a"})
			if r.Reasoning == nil || r.Reasoning.Completed != tc.completed || r.Reasoning.ReasonSteps != tc.steps || tc.completed != (r.Error == "") {
				t.Fatalf("lost trace on return: %+v", r)
			}
		})
	}
}

func TestReplayStrictLookup(t *testing.T) {
	const args = `{"service":"a","from":9007199254740992,"labels":[1,2]}`
	c := Case{Key: "c", Recording: Recording{Calls: []RecordedCall{
		{Tool: "observe", Args: json.RawMessage(args), Outcome: "error", Output: json.RawMessage(`"unavailable"`)},
		{Tool: "observe", Args: json.RawMessage(args), Outcome: "ok", Output: json.RawMessage(`42`)},
	}}}
	calls := []string{`{"service":"b"}`, `{"from":9007199254740993,"service":"a","labels":[1,2]}`, `{"from":9007199254740992,"labels":[2,1],"service":"a"}`, `{"from":9007199254740992,"labels":[1,2],"service":"a"}`, args, args}
	var seen []domain.Observation
	s := &cognitive.Scripted{Fn: func(in cognitive.ReasoningInput) (domain.Decision, error) {
		if len(in.Observations) < len(calls) {
			return query(calls[len(in.Observations)]), nil
		}
		seen = in.Observations
		return domain.Decision{Kind: domain.DecisionFinal, Answer: "unknown"}, nil
	}}
	r := (Replayer{Registry: tools.NewRegistry(replayReader{})}).Replay(t.Context(), s, c)
	if !r.Completed || r.UnrecordedCalls != 4 || len(seen) != 6 {
		t.Fatalf("result=%+v seen=%+v", r, seen)
	}
	for _, i := range []int{0, 1, 2, 5} {
		if seen[i].Outcome == "ok" || seen[i].Content != nil || !strings.Contains(seen[i].Note, "UNRECORDED") {
			t.Fatalf("borrowed observation: %+v", seen[i])
		}
	}
	if seen[3].Outcome != "error" || string(seen[3].Content) != `"unavailable"` || seen[4].Outcome != "ok" || string(seen[4].Content) != "42" {
		t.Fatalf("wrong sequence: %+v", seen)
	}
}

func TestReplayReasoningReachesGate(t *testing.T) {
	replay := func(ref string) Metrics {
		c := Case{Key: "a", GroundTruth: GroundTruth{RootCauseLabels: []string{"pool"}}, Recording: Recording{Calls: []RecordedCall{{Tool: "observe", Args: json.RawMessage("{}"), Outcome: "ok", Output: json.RawMessage("42")}}}}
		s := &cognitive.Scripted{Fn: func(in cognitive.ReasoningInput) (domain.Decision, error) {
			if len(in.Observations) == 0 {
				return query("{}"), nil
			}
			return domain.Decision{Kind: domain.DecisionFinal, Answer: "pool", Hypotheses: []domain.Hypothesis{{Statement: "pool", Status: "VERIFIED", Supports: []string{ref}}}}, nil
		}}
		r := (Replayer{Registry: tools.NewRegistry(replayReader{})}).Replay(t.Context(), s, c)
		return Aggregate([]CaseResult{r})
	}
	base, cand := replay("obs:step3"), replay("obs:step99")
	g := Gate(base, cand, DefaultGate())
	if g.Pass || !strings.Contains(strings.Join(g.Failures, " "), "grounding") {
		t.Fatalf("grounding regression missed: %+v", g)
	}
}

func TestGateRequiresCompleteCoverage(t *testing.T) {
	base := Metrics{N: 2, Reasoning: &reasoning.Summary{N: 2}}
	for _, m := range []Metrics{{N: 2}, {N: 2, Reasoning: &reasoning.Summary{N: 1}}, {N: 1, Reasoning: &reasoning.Summary{N: 1}}, {N: 2, Reasoning: base.Reasoning, UnrecordedCalls: 1}} {
		if Gate(base, m, DefaultGate()).Pass || Gate(m, base, DefaultGate()).Pass {
			t.Errorf("incomplete coverage passed: %+v", m)
		}
	}
}

func TestGateRequiresCompletedCases(t *testing.T) {
	m := Metrics{N: 1, Reasoning: &reasoning.Summary{N: 1}}
	if g := Gate(m, m, DefaultGate()); g.Pass || g.Verdict != VerdictInconclusive {
		t.Fatalf("no completion: %+v", g)
	}
}

func TestReplayScopesAreSeparateAndGroundingIsMandatory(t *testing.T) {
	seen := map[string]bool{}
	c := Case{Key: "case", ServiceID: "orders", GroundTruth: GroundTruth{RootCauseLabels: []string{"pool"}}}
	strat := &cognitive.Scripted{Fn: func(in cognitive.ReasoningInput) (domain.Decision, error) {
		if in.Call.TenantID != "tenant" || seen[in.Call.RunID] {
			t.Errorf("scope collision: %+v", in.Call)
		}
		seen[in.Call.RunID] = true
		return domain.Decision{Kind: domain.DecisionFinal, Answer: "ruled out pool"}, nil
	}}
	for _, id := range []string{"base", "candidate"} {
		r := (Replayer{TenantID: "tenant", EvaluationID: id, Registry: tools.NewRegistry(), Grader: SubstringGrader}).Replay(t.Context(), strat, c)
		if r.RootCauseHit || r.ReasonCode == "" {
			t.Errorf("diagnostic grader eligible: %+v", r)
		}
	}
}

func TestManifestBindsEnvironmentAndToolScope(t *testing.T) {
	a, b := Case{ID: "1", Key: "a", Environment: "prod", AllowedTools: []string{"observe"}}, Case{ID: "2", Key: "b"}
	hash := func(cs ...Case) string {
		v, err := DatasetManifest(cs)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	want := hash(a, b)
	a.ID = "3"
	if hash(b, a) != want {
		t.Fatal("storage order affected manifest")
	}
	a.Environment = "staging"
	if hash(a, b) == want {
		t.Fatal("environment not bound")
	}
	a.Environment = "prod"
	a.AllowedTools = nil
	if hash(a, b) == want {
		t.Fatal("tool restrictions not bound")
	}
}
