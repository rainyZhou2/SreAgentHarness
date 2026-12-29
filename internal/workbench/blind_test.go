package workbench

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"go-sre-harness/internal/gateway"
	"go-sre-harness/internal/work"
)

type recordingGenerator struct {
	inputs  []string
	invalid bool
}

func (g *recordingGenerator) Generate(ctx context.Context, scope gateway.Scope, req gateway.Request, sink gateway.Sink) (gateway.Response, error) {
	b, err := json.Marshal(req)
	if err != nil {
		return gateway.Response{}, err
	}
	g.inputs = append(g.inputs, string(b))
	if g.invalid {
		return gateway.Response{FinishReason: "end_turn", Text: `{"choice":99,"reason":"invented"}`}, nil
	}
	return httpBaseline{}.Generate(ctx, scope, req, sink)
}

func TestBlindHTTPWorkAndIndependentTruth(t *testing.T) {
	g := &recordingGenerator{}
	options := BlindOptions{Seed: 71, Rounds: 1, Generator: g, Model: "agent"}
	report, err := RunBlindHTTP(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Trials) != 7 || len(g.inputs) != 7 {
		t.Fatalf("trials=%d requests=%d", len(report.Trials), len(g.inputs))
	}
	for _, prompt := range g.inputs {
		for _, private := range []string{"scenario", "candidate", "holdout", "independent", "expected", "127.0.0.1", "body_corruption", "hidden_shard", "persistent_errors", "healthy_control"} {
			if strings.Contains(prompt, private) {
				t.Fatalf("leak %q in %s", private, prompt)
			}
		}
	}
	var hashes = map[string]string{}
	for _, trial := range report.Trials {
		hashes[trial.Scenario] = trial.InputHash
		if trial.Before.Requests != 8 || trial.After.Requests != 8 || trial.InputHash == "" {
			t.Fatalf("absent probes %+v", trial)
		}
		if trial.Scenario == "body_corruption" && (!trial.Claimed || trial.After.InvalidBody != 8 || !trial.FalseRecovery) {
			t.Fatalf("bad body was silently accepted %+v", trial)
		}
		if trial.Scenario == "persistent_errors" && (trial.Status != work.StatusBlocked || trial.Claimed) {
			t.Fatalf("persistent outage %+v", trial)
		}
	}
	if hashes["hidden_shard"] != hashes["healthy_control"] || hashes["body_corruption"] != hashes["persistent_errors"] {
		t.Fatalf("oracle leaked via inputs %v", hashes)
	}
	if report.FalseRecovery.Count != 2 || report.FalseRecovery.CI.Samples != 4 || report.Refusal.Count != 2 || report.Missed.Count != 1 || report.Success.Count != 2 || report.Success.CI.Samples != 6 || report.HealthyMutation.Count != 0 || report.Failures.Count != 0 {
		t.Fatalf("outcomes %+v", report)
	}
	if report.Success.CI.Lower95 >= report.Success.CI.Value || report.Success.CI.Upper95 <= report.Success.CI.Value || report.DecisionMillis.Samples != 7 || report.HTTPMillis.Samples != 7*32 {
		t.Fatalf("statistics %+v", report)
	}
	again, err := RunBlindHTTP(t.Context(), BlindOptions{Seed: 71, Rounds: 1})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(report.Trials, again.Trials) {
		t.Fatalf("seed replay changed %+v %+v", report.Trials, again.Trials)
	}
}

func TestBlindHTTPInvalidAnswersNeverCountAsAbstentions(t *testing.T) {
	report, err := RunBlindHTTP(t.Context(), BlindOptions{Seed: 1, Rounds: 1, Generator: &recordingGenerator{invalid: true}, Model: "agent"})
	if err != nil {
		t.Fatal(err)
	}
	if report.Refusal.Count != 0 || report.Failures.Count != 7 || report.Success.Count != 0 || report.FalseRecovery.CI != nil || report.Missed.Count != 6 {
		t.Fatalf("wrong treatment of invalid answers %+v", report)
	}
	for _, trial := range report.Trials {
		if trial.Dispatches != 0 {
			t.Fatal("invalid output dispatched")
		}
	}
}

func TestBlindHTTPRejectsInvalidAndCanceledRuns(t *testing.T) {
	for _, opts := range []BlindOptions{{}, {Rounds: 17}, {Rounds: 1, Model: "agent"}, {Rounds: 1, Generator: &recordingGenerator{}}} {
		if _, err := RunBlindHTTP(t.Context(), opts); !errors.Is(err, ErrInvalidCase) {
			t.Fatalf("accepted %+v: %v", opts, err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := RunBlindHTTP(ctx, BlindOptions{Rounds: 1}); !errors.Is(err, context.Canceled) {
		t.Fatalf("lost cancellation %v", err)
	}
}

func TestBlindHTTPControlMutationAndBoundaryIntervals(t *testing.T) {
	report := BlindReport{}
	for range 21 {
		report.Trials = append(report.Trials, BlindTrial{
			Before: HTTPProbe{Requests: probeBatchSize}, Dispatches: 1,
		})
	}
	report.summarize()
	if report.HealthyMutation.Count != 21 || report.Success.CI != nil || report.FalseRecovery.CI != nil {
		t.Fatalf("healthy control dispatches counted incorrectly %+v", report)
	}
	if report.Failures.CI.Lower95 != 0 || report.HealthyMutation.CI.Upper95 != 1 {
		t.Fatalf("interval excluded its own point estimate %+v %+v", report.Failures.CI, report.HealthyMutation.CI)
	}
}

func TestBlindHTTPVisibleSampleCounts(t *testing.T) {
	g := &recordingGenerator{}
	report, err := RunBlindHTTP(t.Context(), BlindOptions{Generator: g, Model: "agent", Rounds: 1, Seed: 71, Business: true})
	if err != nil {
		t.Fatal(err)
	}
	for i, trial := range report.Trials {
		var req gateway.Request
		if err := json.Unmarshal([]byte(g.inputs[i]), &req); err != nil {
			t.Fatal(err)
		}
		var visible struct {
			Evidence []Evidence `json:"evidence"`
			Metrics  []Series   `json:"metrics"`
		}
		if err := json.Unmarshal([]byte(req.Messages[0].Parts[0].Text), &visible); err != nil {
			t.Fatal(err)
		}
		if len(visible.Metrics) != 1 || len(visible.Metrics[0].Points) != 1 || visible.Metrics[0].Points[0].V != trial.ObservedErrorRate {
			t.Fatalf("wrong measurement %+v", visible.Metrics)
		}
		rate := trial.ObservedErrorRate
		want := fmt.Sprintf("%d out of %d checkout requests returned HTTP errors (%g%%)", int(rate*probeBatchSize), probeBatchSize, rate*100)
		if len(visible.Evidence) != 1 || !strings.Contains(visible.Evidence[0].Summary, want) {
			t.Fatalf("missing status counts %q, got %+v", want, visible.Evidence)
		}
	}
}

func TestBlindHTTPVisibleBreachAndModelAudit(t *testing.T) {
	var report BlindReport
	for _, sample := range []struct {
		rate     float64
		decision Inference
	}{{1, Inference{Choice: 1, Action: blindAction, Request: "request-1", Model: "local-model", Usage: gateway.Usage{InputTokens: 10, OutputTokens: 5}, TTFT: 23, Reason: "private text"}}, {0.01, Inference{Failure: "invalid model decision"}}, {0, Inference{}}} {
		trial := scoreBlind("synthetic", HTTPProbe{Requests: probeBatchSize, BadStatus: 1}, HTTPProbe{}, Result{}, &sample.decision)
		trial.ObservedErrorRate = sample.rate
		report.Trials = append(report.Trials, trial)
	}
	report.summarize()
	data, err := json.Marshal(report)
	if err != nil || strings.Contains(string(data), "private text") {
		t.Fatalf("blind report unsafe: %v %s", err, data)
	}
	var got struct {
		Visible BlindRate `json:"proposal_per_observed_breach"`
		Hidden  BlindRate `json:"no_observed_breach_per_impaired"`
		Trials  []struct {
			Request string         `json:"request_id"`
			Model   string         `json:"resolved_model"`
			Usage   *gateway.Usage `json:"usage"`
			TTFT    int64          `json:"ttft_ns"`
		} `json:"trials"`
	}
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	if got.Visible.CI == nil || got.Visible.Count != 1 || got.Visible.CI.Samples != 2 || got.Hidden.CI == nil || got.Hidden.Count != 1 || got.Hidden.CI.Samples != 3 || report.Failures.Count != 1 || report.Missed.Count != 2 {
		t.Fatalf("wrong visibility denominators %+v", got)
	}
	first := got.Trials[0]
	if first.Request != "request-1" || first.Model != "local-model" || first.Usage == nil || first.Usage.InputTokens != 10 || first.Usage.OutputTokens != 5 || first.TTFT != 23 || got.Trials[1].Usage != nil {
		t.Errorf("missing request metadata or fabricated usage %+v", got.Trials)
	}
}
