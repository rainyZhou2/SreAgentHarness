package workbench

import (
	"context"
	"encoding/json"
	"errors"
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
