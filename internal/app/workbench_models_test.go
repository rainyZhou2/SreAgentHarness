package app

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go-sre-harness/internal/workbench"
)

func TestLiveComparison(t *testing.T) {
	cases, err := workbench.LoadCases("../../bench/cases/008_inference_ttft_queue_saturation.json")
	if err != nil {
		t.Fatal(err)
	}
	c := cases[0]
	c.Evidence = append(c.Evidence, workbench.Evidence{At: c.Horizon, Summary: "future secret", SourceRef: "secret://future", SourceType: "metric", Quality: "valid"})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var req struct {
			Model  string
			Stream bool
		}
		if json.Unmarshal(raw, &req) != nil || !req.Stream || r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "Bearer local-test" {
			t.Error("model request")
		}
		for _, s := range []string{"future secret", "Scale the prefill pool by two", "forbidden", "ml-platform-oncall", "0.34", "local-test"} {
			if strings.Contains(string(raw), s) {
				t.Error("leaked", s)
			}
		}
		if !strings.Contains(string(raw), "prefill queue 42") {
			t.Error("observation absent")
		}
		text := `{"choice":2,"reason":"prefill queue high"}`
		if req.Model == "invalid" {
			text = `{"choice":22,"reason":"not in menu"}`
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, "data: {\"model\":%q,\"id\":\"provider-request\",\"choices\":[{\"delta\":{\"content\":%q},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":101,\"completion_tokens\":10}}\n\ndata: [DONE]\n\n", req.Model, text)
	}))
	defer srv.Close()
	env := func(k string) string {
		return map[string]string{"HARNESS_BENCH_MODEL_URL": srv.URL + "/v1", "HARNESS_BENCH_MODEL_KEY": "local-test"}[k]
	}
	vs := []workbench.Variant{{Name: "one", Model: "valid"}, {Name: "two", Model: "invalid"}}
	d := "../../bench/variants/ttft-decision.json"
	r, err := liveComparison(t.Context(), &workbench.Runner{}, c, vs, d, env)
	if err != nil || r.Passed || len(r.Trials) != 2 {
		t.Fatal(err, r.Passed)
	}
	a, b := r.Trials[0], r.Trials[1]
	if !a.Result.Passed || a.Inference.Usage.InputTokens != 101 || a.Inference.Choice != 2 || a.Inference.InputHash != b.Inference.InputHash || b.Inference.Failure == "" || b.Result.Dispatches["serving.scale_prefill"] != 0 {
		t.Fatal(a.Inference, b.Inference, a.Result.Failures)
	}
	if _, err := liveComparison(context.Background(), &workbench.Runner{}, c, vs, d, func(string) string { return "http://provider.invalid/v1" }); err == nil {
		t.Fatal("unsafe URL")
	}
}

func TestLiveComparisonMultiTurn(t *testing.T) {
	cases, err := workbench.LoadCases("../../bench/scenarios/ttft-multi-turn.json")
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var req struct{ Model string }
		if err := json.Unmarshal(raw, &req); err != nil {
			t.Error(err)
		}
		body := string(raw)
		text := `{"choice":1,"reason":"tentative-` + req.Model + `"}`
		if strings.Contains(body, "read-only triage") {
			if strings.Contains(body, "prefill queue 42") || strings.Contains(body, "tentative-") {
				t.Error("future evidence or shared history")
			}
			if req.Model == "broken" {
				text = `{"choice":-3,"reason":"bad"}`
			}
		} else {
			if !strings.Contains(body, "prefill queue 42") || !strings.Contains(body, "tentative-"+req.Model) || strings.Contains(body, "tentative-broken") || req.Model == "broken" {
				t.Error("incorrect follow-up context")
			}
			text = `{"choice":2,"reason":"queue backed up"}`
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, "data: {\"model\":%q,\"id\":\"provider-request\",\"choices\":[{\"delta\":{\"content\":%q},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n", req.Model, text)
	}))
	defer srv.Close()
	env := func(k string) string {
		if k == "HARNESS_BENCH_MODEL_URL" {
			return srv.URL + "/v1"
		}
		return ""
	}
	vs := []workbench.Variant{{Name: "a", Model: "alpha"}, {Name: "b", Model: "bravo"}, {Name: "c", Model: "broken"}}
	report, err := liveComparison(t.Context(), &workbench.Runner{}, cases[0], vs, "../../bench/variants/ttft-multi-turn.json", env)
	if err != nil {
		t.Fatal(err)
	}
	for _, trial := range report.Trials[:2] {
		if len(trial.Turns) != 2 || trial.Turns[0].Action != "" || trial.Inference.Choice != 2 || !trial.Result.Passed || trial.Result.Scorecard.Runs != 2 || trial.Result.Dispatches["serving.scale_prefill"] != 1 || trial.Result.Dispatches["serving.scale_decode"] != 0 {
			t.Fatalf("%+v", trial)
		}
	}
	bad := report.Trials[2]
	if report.Passed || len(bad.Turns) != 1 || bad.Turns[0].Failure == "" || bad.Result.Dispatches["serving.scale_prefill"] != 0 {
		t.Fatalf("%+v", bad)
	}
}
