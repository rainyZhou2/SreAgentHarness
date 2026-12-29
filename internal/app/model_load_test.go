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
	res := gateway.Response{ModelRequestID: sc.RunID, ResolvedModel: "chosen", TTFT: time.Millisecond, Usage: gateway.Usage{InputTokens: 3, OutputTokens: 2}, Text: `{"choice":0,"reason":"private answer"}`}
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
