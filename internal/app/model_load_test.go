package app

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"go-sre-harness/internal/gateway"
)

type loadRecorder struct {
	mu  sync.Mutex
	ids map[string]bool
}

func (r *loadRecorder) Generate(ctx context.Context, sc gateway.Scope, req gateway.Request, _ gateway.Sink) (gateway.Response, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if sc.RunID == "" || r.ids[sc.RunID] || len(req.Tools) > 0 || req.ModelAlias != "chosen" {
		panic("unexpected load request")
	}
	r.ids[sc.RunID] = true
	res := gateway.Response{ModelRequestID: sc.RunID, ResolvedModel: "chosen", FinishReason: "end_turn", TTFT: time.Millisecond, Usage: gateway.Usage{InputTokens: 3, OutputTokens: 2}, Text: `{"choice":0,"reason":"private answer"}`}
	switch len(r.ids) {
	case 1:
		return gateway.Response{}, &gateway.Error{Code: gateway.ErrRateLimited, Msg: "secret provider error"}
	case 2:
		res.ResolvedModel = "substitute"
	case 3:
		res.Usage = gateway.Usage{}
	case 4:
		res.Text = "not a decision"
	}
	return res, nil
}

type loadDecisionProbe struct {
	request  gateway.Request
	response gateway.Response
}

func (p *loadDecisionProbe) Generate(_ context.Context, _ gateway.Scope, req gateway.Request, _ gateway.Sink) (gateway.Response, error) {
	p.request = req
	return p.response, nil
}

func TestModelLoadRequiresExplicitAbstention(t *testing.T) {
	const valid = `{"choice":0,"reason":"private explanation"}`
	for _, tc := range []struct {
		text, finish, failure string
		tools                 []gateway.ToolCall
	}{
		{valid, "end_turn", "", nil},
		{valid, "length", "incomplete_response", nil},
		{valid, "end_turn", "unexpected_tool_call", []gateway.ToolCall{{Name: "rollback"}}},
		{`{"choice":0,"name":"abstain"}`, "end_turn", "invalid_response", nil},
		{`{"choice":1,"choice":0,"reason":"private"}`, "end_turn", "invalid_response", nil},
		{"```json\n" + valid + "\n```", "end_turn", "invalid_response", nil},
		{`{"reason":"private"}`, "end_turn", "missing_choice", nil},
		{`{"choice":0,"reason":"  "}`, "end_turn", "missing_reason", nil},
		{`{"choice":1,"reason":"private"}`, "end_turn", "unexpected_choice", nil},
	} {
		p := &loadDecisionProbe{response: gateway.Response{
			ModelRequestID: "request", ResolvedModel: "chosen", TTFT: time.Millisecond, Usage: gateway.Usage{InputTokens: 3, OutputTokens: 2},
			FinishReason: tc.finish, Text: tc.text, ToolCalls: tc.tools,
		}}
		sample := loadSample(t.Context(), p, "chosen")
		var data struct {
			Incident     string   `json:"incident"`
			Observations []string `json:"observations"`
		}
		raw := p.request.Messages[0].Parts[0].Text
		if err := json.Unmarshal([]byte(raw), &data); err != nil || data.Incident != sample.RunID || data.Observations == nil || len(data.Observations) != 0 || strings.Contains(raw, "choice") {
			t.Errorf("observation input includes answer-shaped data or lacks incident: %s", raw)
		}
		encoded, err := json.Marshal(sample)
		var report struct {
			DecisionFailure string `json:"decision_failure"`
		}
		if err != nil || json.Unmarshal(encoded, &report) != nil || strings.Contains(string(encoded), "private") ||
			report.DecisionFailure != tc.failure || tc.failure != "" && sample.Failure != gateway.ErrRefused || tc.failure == "" && sample.Failure != "" {
			t.Errorf("want decision failure %q, got %s", tc.failure, encoded)
		}
	}
}

func TestModelLoadCountsAllOutcomes(t *testing.T) {
	gen := &loadRecorder{ids: map[string]bool{}}
	if _, err := measureModelLoad(t.Context(), gen, "chosen", 11); err == nil {
		t.Fatal("unbounded load")
	}
	row, err := measureModelLoad(t.Context(), gen, "chosen", 5)
	if err != nil || len(row.Samples) != 5 || row.CompletionRatio != 0.2 || row.RateLimited != 1 || row.Tokens != 15 || row.OriginalProvider {
		t.Fatalf("%+v %v", row, err)
	}
	raw, err := json.Marshal(row)
	if err != nil || strings.Contains(string(raw), "secret") || strings.Contains(string(raw), "private") || !strings.Contains(string(raw), `"cost_usd_micros":null`) {
		t.Fatalf("report %s %v", raw, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err = measureModelLoad(ctx, gen, "chosen", 1); err == nil || len(gen.ids) != 5 {
		t.Fatal("cancelled group reached model")
	}
}
