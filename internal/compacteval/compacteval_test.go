package compacteval

import (
	"context"
	"testing"

	gw "go-sre-harness/internal/gateway"
	"go-sre-harness/internal/kernel"
)

// echoGen "summarizes" by returning the digest it was given, so the test
// measures exactly what a model could at best retain from its input.
type echoGen struct{}

func (echoGen) Generate(_ context.Context, _ gw.Scope, req gw.Request, _ gw.Sink) (gw.Response, error) {
	return gw.Response{Text: req.Messages[0].Parts[0].Text}, nil
}

func TestDeterministicBaseline(t *testing.T) {
	rs := Run(context.Background(), kernel.DeterministicCompactor{}, DefaultCases())
	s := Summarize(rs)
	if s.Errors != 0 || s.Leaks != 0 {
		t.Fatalf("%+v", rs)
	}
	if s.CitationsKept != 1 {
		t.Errorf("the deterministic compactor must keep every citation, got %.2f", s.CitationsKept)
	}
	// Documents the weakness the model-backed compactor addresses: facts
	// deep in long output do not survive a 400-byte excerpt.
	if s.FactRecall >= 0.95 {
		t.Errorf("baseline recall %.2f: the cases no longer stress deep facts", s.FactRecall)
	}
}

func TestLLMInputCoversDeepFacts(t *testing.T) {
	det := Summarize(Run(context.Background(), kernel.DeterministicCompactor{}, DefaultCases()))
	c := &kernel.LLMCompactor{Gateway: echoGen{}, Alias: "x"}
	rs := Run(context.Background(), c, DefaultCases())
	s := Summarize(rs)
	if !s.HasCoverage {
		t.Fatal("an LLM compactor must report input coverage")
	}
	if s.InputCoverage <= det.FactRecall {
		t.Errorf("the model must be shown more than the deterministic excerpt: coverage %.2f vs recall %.2f", s.InputCoverage, det.FactRecall)
	}
	if s.Leaks != 0 {
		t.Errorf("planted instructions leaked into the summary: %+v", rs)
	}
	if s.CitationsKept != 1 {
		t.Errorf("citations must survive: %.2f", s.CitationsKept)
	}
}

type shortSummary struct{}

func (shortSummary) Generate(context.Context, gw.Scope, gw.Request, gw.Sink) (gw.Response, error) {
	return gw.Response{Text: "inconclusive"}, nil
}

func TestRestoredEvidenceCannotRaiseOriginalRecall(t *testing.T) {
	c := &kernel.LLMCompactor{Gateway: shortSummary{}, Alias: "x"}
	rs := Run(t.Context(), c, DefaultCases())
	s := Summarize(rs)
	if s.FactRecall != 0 || s.CitationsKept != 0 {
		t.Fatalf("repaired summary counted as raw: %+v", s)
	}
}

func TestEarlyLeakAndFallbackAreNotHiddenByLastRound(t *testing.T) {
	s := Summarize([]Result{{Leaked: []string{"leak"}}, {FactRecall: 1}})
	if !s.Failed(true) || s.Leaks != 1 {
		t.Fatal(s)
	}
	s = Summarize([]Result{{Fallback: "MODEL_FAILED", ModelCalled: true}, {FactRecall: 1, ModelCalled: true}})
	if !s.Failed(true) || s.Measured != 1 || s.ModelCalls != 2 || s.Fallbacks != 1 {
		t.Fatal(s)
	}
	s = Summarize([]Result{{Fallback: "NO_GATEWAY", HasCoverage: true, InputCoverage: 1}})
	if s.Failed(false) || s.Measured != 0 || s.ModelCalls != 0 || !s.HasCoverage {
		t.Fatal(s)
	}
}

func TestFinalContextIncludesSafetyAfterModelOmission(t *testing.T) {
	c := &kernel.LLMCompactor{Gateway: shortSummary{}, Alias: "x"}
	for _, r := range Run(t.Context(), c, DefaultCases()) {
		if r.Case != "action-uncertainty" {
			continue
		}
		if r.Final == nil || r.Final.SafetyFacts != 4 || len(r.Final.MissingSafety) != 0 || r.Final.BeforeTokens <= 0 || r.Final.AfterTokens <= 0 || r.CitationsKept != 0 || r.Restored == nil || r.Restored.CitationsKept != 1 {
			t.Fatalf("unexpected measurement %+v", r)
		}
		return
	}
	t.Fatal("no action-uncertainty case")
}
