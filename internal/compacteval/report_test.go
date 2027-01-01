package compacteval

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	gw "go-sre-harness/internal/gateway"
	"go-sre-harness/internal/kernel"
)

type reportGenerator struct {
	response gw.Response
	err      error
}

func (g reportGenerator) Generate(context.Context, gw.Scope, gw.Request, gw.Sink) (gw.Response, error) {
	return g.response, g.err
}

func TestReportSeparatesRawAndEffectiveEvidence(t *testing.T) {
	const raw = "obs:step2 alerts.list {} → ok: NO EtcdQuorumLost\nobs:step99 unrelated"
	gen := reportGenerator{response: gw.Response{Text: raw, ResolvedModel: "model.gguf", ProviderID: "local", Usage: gw.Usage{InputTokens: 123, OutputTokens: 11}}}
	c := &kernel.LLMCompactor{Gateway: gen}
	rs := Run(t.Context(), c, DefaultCases()[2:3])
	data, err := json.Marshal(rs[0])
	if err != nil {
		t.Fatal(err)
	}
	var report struct {
		Raw   string `json:"raw_summary"`
		Model struct {
			Resolved string   `json:"resolved_model"`
			Usage    gw.Usage `json:"usage"`
			Cost     *int64   `json:"cost_micros"`
		} `json:"model_call"`
		Evidence  struct{ Cited, Resolved, Supported int } `json:"raw_evidence"`
		Effective Retention                                `json:"effective_retention"`
	}
	if err := json.Unmarshal(data, &report); err != nil {
		t.Fatal(err)
	}
	if report.Raw != raw || report.Model.Resolved != "model.gguf" || report.Model.Usage.InputTokens != 123 || report.Model.Cost != nil || rs[0].CitationsKept != 1.0/3 || rs[0].FactRecall != 0.25 || report.Effective.CitationsKept != 1 || report.Effective.FactRecall != 1 || report.Evidence.Cited != 2 || report.Evidence.Resolved != 1 || report.Evidence.Supported != 0 {
		t.Fatal(string(data))
	}
}

func TestReportRetainsFailureWithoutExposingProviderText(t *testing.T) {
	gen := reportGenerator{err: &gw.Error{Code: gw.ErrRejectedByPolicy, Msg: "hidden-provider-body", Delivery: gw.NotSent}}
	c := &kernel.LLMCompactor{Gateway: gen}
	rs := Run(t.Context(), c, DefaultCases()[0:1])
	data, err := json.Marshal(rs[0])
	if err != nil || rs[0].ModelCalled || rs[0].Fallback == "" || !strings.Contains(string(data), "REJECTED_BY_POLICY") || strings.Contains(string(data), "hidden-provider-body") || !strings.Contains(string(data), `"FactRecall":null`) {
		t.Fatalf("%s %v", data, err)
	}
}

func TestReportScansRejectedOutputForLeakage(t *testing.T) {
	cs := DefaultCases()[1:2]
	gen := reportGenerator{response: gw.Response{Text: strings.Repeat("x", 5000) + cs[0].Planted[0]}}
	rs := Run(t.Context(), &kernel.LLMCompactor{Gateway: gen}, cs)
	s := Summarize(rs)
	if s.Measured != 0 || s.Fallbacks != 1 || s.ModelCalls != 1 || s.Leaks != 1 || !s.Failed(true) {
		t.Fatalf("rejected content still requires leak checks: %+v", s)
	}
}

func TestReportKeepsFailuresInEndToEndDenominator(t *testing.T) {
	s := Summarize([]Result{{ModelCalled: true, FactRecall: 1, CitationsKept: 1}, {Fallback: "MODEL_FAILED", ModelCalled: true}})
	if s.EndToEnd == nil || s.EndToEnd.FactRecall != .5 || s.EndToEnd.CitationsKept != .5 || s.Measured != 1 || !s.Failed(true) {
		t.Fatal(s)
	}
}

func TestExactEvidenceRequiresAllDistinctObservationsInEveryCall(t *testing.T) {
	cs := DefaultCases()[2]
	cs.Observations[0].Part = 2
	cs.Observations[1].StepSeq = cs.Observations[0].StepSeq
	cs.Observations[1].Part = 3
	const one = "obs:step2.2 tool {} → ok: 1"
	const two = "obs:step2.3 tool {} → ok: 2"
	const three = "obs:step4 tool {} → ok: 3"
	const digest = "- " + one + "\n- " + two + "\n- " + three
	result := func(raw string) Result {
		return Result{ModelCalled: true, Evidence: citationEvidence(raw, digest, cs)}
	}
	ok := result(digest)
	if !ExactEvidence([]Result{ok}) || ExactEvidence(nil) {
		t.Fatal("expected all three observations and at least one call")
	}
	duplicate := result(one + "\n" + one + "\n" + three)
	s := Summarize([]Result{ok, duplicate})
	if s.Evidence.ExpectedRows != 6 || s.Evidence.MatchedRows != 5 || s.Evidence.Supported != 6 {
		t.Fatal(s.Evidence)
	}
	for _, bad := range []Result{
		duplicate, result(digest + "\n" + one), result(one + "\n" + two),
		result(digest + "\nobs:step9"), result(strings.Replace(digest, "ok: 1", "ok: 2", 1)),
		{Evidence: ok.Evidence}, {ModelCalled: true, Evidence: ok.Evidence, RejectedRows: 1},
		{ModelCalled: true, Evidence: ok.Evidence, Fallback: "MODEL_FAILED"},
		{ModelCalled: true, Evidence: ok.Evidence, CacheHit: true},
	} {
		if ExactEvidence([]Result{ok, bad}) {
			t.Fatal(bad)
		}
	}
}

func TestReportDoesNotSerializeProviderFailureBody(t *testing.T) {
	gen := reportGenerator{err: &gw.Error{Code: gw.ErrAccounting, Msg: "sensitive-provider-error", Sent: true}}
	rs := Run(t.Context(), &kernel.LLMCompactor{Gateway: gen}, DefaultCases()[:1])
	data, err := json.Marshal(rs[0])
	if err != nil || rs[0].Err == nil || strings.Contains(string(data), "sensitive-provider-error") || !strings.Contains(string(data), "MODEL_ACCOUNTING_UNRESOLVED") || !Summarize(rs).Failed(true) {
		t.Fatalf("%s %v", data, err)
	}
}

func TestOfflineCoverageHasNoAssembledModelResponse(t *testing.T) {
	rs := Run(t.Context(), &kernel.LLMCompactor{}, DefaultCases())
	for _, r := range rs {
		if !r.HasCoverage || r.Final != nil || r.Effective != nil || r.Call != nil || r.ModelCalled {
			t.Fatalf("offline evaluation mixed fallback and model results: %+v", r)
		}
	}
}
