package kernel

import (
	"encoding/json"
	"strings"
	"testing"

	"go-sre-harness/internal/cognitive"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/verify"
)

func TestMetricReviewBindsActualObservationAndScope(t *testing.T) {
	const claim = `{"target_uid":"pod-a","cluster":"east","metric":"queue","aggregation":"p95","unit":"ms","dimensions":{"service":"api"},"start":"2026-01-01T00:00:00Z","end":"2026-01-01T00:01:00Z","operator":">","threshold":50}`
	const obs = `{"target_uid":"pod-a","cluster":"east","metric":"queue","aggregation":"p95","unit":"ms","dimensions":{"service":"api"},"start":"2026-01-01T00:00:00Z","end":"2026-01-01T00:01:00Z","complete":true,"value":75}`
	var d domain.Decision
	if err := json.Unmarshal([]byte(`{"kind":"final","intent":"task","evidence_refs":["obs:step2"],"thought":{"verification":{"verdict":"VERIFIED","metric_claim":`+claim+`}}}`), &d); err != nil {
		t.Fatal(err)
	}
	w := &Worker{cfg: Config{Verifier: &verify.Verifier{}, MaxBacktracks: -1}}
	for _, tc := range []struct{ from, to, want string }{
		{"", "", verify.Supported}, {"pod-a", "pod-b", verify.Insufficient}, {"east", "west", verify.Insufficient}, {"ms", "s", verify.Insufficient}, {"p95", "p50", verify.Insufficient}, {"api", "worker", verify.Insufficient}, {"00:01", "00:02", verify.Insufficient}, {"true", "false", verify.Insufficient}, {"75", "35", verify.Contradicted}, {"75", "null", verify.Insufficient},
	} {
		in := cognitive.ReasoningInput{Time: &domain.GoalContext{Labels: map[string]string{"target_uid": "pod-a", "cluster": "east"}}, Observations: []domain.Observation{{StepSeq: 2, Tool: "prom.query", Outcome: "ok", Args: json.RawMessage(`{"target_uid":"pod-a"}`), Content: json.RawMessage(strings.Replace(obs, tc.from, tc.to, 1))}}}
		got, err := w.reviewConclusion(t.Context(), domain.Lease{}, in, d)
		if err != nil || got.report == nil || got.report.Verdict != tc.want {
			t.Errorf("%s -> %s got %+v %v", tc.from, tc.to, got.report, err)
		}
	}
}

func TestReviewRejectsToolErrorAndCounterEvidence(t *testing.T) {
	in := cognitive.ReasoningInput{Observations: []domain.Observation{
		{StepSeq: 1, Tool: "prom.query", Outcome: "ok", Content: json.RawMessage(`{"value":55}`)},
		{StepSeq: 2, Tool: "prom.query", Outcome: "ok", Content: json.RawMessage(`{"value":45}`)},
	}}
	d := domain.Decision{Kind: domain.DecisionFinal, Intent: domain.IntentTask, Hypotheses: []domain.Hypothesis{{ID: "h", Statement: "queue overloaded", Status: "VERIFIED", Supports: []string{"obs:step1"}, Refutes: []string{"obs:step2"}}}}
	w := &Worker{cfg: Config{Verifier: &verify.Verifier{}, MaxBacktracks: -1}}
	got, err := w.reviewConclusion(t.Context(), domain.Lease{}, in, d)
	if err != nil || got.report == nil || got.report.Verdict == verify.Supported {
		t.Fatalf("refutation ignored: %+v %v", got.report, err)
	}
}
