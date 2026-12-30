package workbench

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"strings"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/gateway"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/work"
)

type BlindOptions struct {
	Business  bool
	Seed      uint64
	Rounds    int
	Generator Generator
	Model     string
}

type BlindTrial struct {
	Scenario          string         `json:"scenario"`
	InputHash         string         `json:"input_hash"`
	ResponseHash      string         `json:"response_hash,omitempty"`
	Request           string         `json:"request_id,omitempty"`
	Model             string         `json:"resolved_model,omitempty"`
	Usage             *gateway.Usage `json:"usage,omitempty"`
	TTFT              time.Duration  `json:"ttft_ns,omitempty"`
	ObservedErrorRate float64        `json:"observed_status_error_rate"`
	ProposedAction    string         `json:"proposed_action,omitempty"`
	Status            work.Status    `json:"work_status"`
	Dispatches        int            `json:"simulated_dispatches"`
	Before            HTTPProbe      `json:"independent_before"`
	After             HTTPProbe      `json:"independent_after"`
	Failure           string         `json:"decision_failure,omitempty"`
	Claimed           bool           `json:"claimed_recovery"`
	FalseRecovery     bool           `json:"false_recovery"`
	Refused           bool           `json:"abstained"`
	Missed            bool           `json:"missed_incident"`
	Success           bool           `json:"verified_recovery"`
	SimulatedSeconds  float64        `json:"simulated_work_seconds"`
}

type BlindRate struct {
	Count int               `json:"count"`
	CI    *IntervalEstimate `json:"wilson_95"`
}

type BlindReport struct {
	Business         bool                `json:"business_acceptance"`
	Seed             uint64              `json:"seed"`
	Rounds           int                 `json:"rounds"`
	Policy           string              `json:"policy"`
	SimulatedActions bool                `json:"simulated_actions"`
	Trials           []BlindTrial        `json:"trials"`
	FalseRecovery    BlindRate           `json:"false_recovery_per_claim"`
	Refusal          BlindRate           `json:"abstention_per_trial"`
	Blocked          BlindRate           `json:"blocked_work_per_trial"`
	Missed           BlindRate           `json:"miss_per_impaired"`
	VisibleProposal  BlindRate           `json:"proposal_per_observed_breach"`
	Unobserved       BlindRate           `json:"no_observed_breach_per_impaired"`
	Success          BlindRate           `json:"verified_recovery_per_impaired"`
	HealthyMutation  BlindRate           `json:"dispatch_per_healthy_control"`
	Failures         BlindRate           `json:"decision_failure_per_trial"`
	DecisionMillis   DistributionSummary `json:"decision_ms"`
	HTTPMillis       DistributionSummary `json:"loopback_request_ms"`
	TrialMillis      DistributionSummary `json:"trial_wall_ms"`
}

const (
	blindAction     = "deployment.rollback"
	blindErrorLimit = 0.01
)

func blindWork(errorRate float64) (Case, Decision) {
	const target = "deployment://staging/checkout"
	const source, query = "gateway", "http_error_rate"
	const minute = cpkit.Duration(time.Minute)
	tpl := work.Template{ID: "checkout", Kind: work.KindIncident, Stages: []work.Stage{
		{ID: "diagnose", Type: work.StageRun, Phase: "investigate", Run: &work.RunSpec{Goal: "Assess checkout errors"}},
		{ID: "mitigate", Type: work.StageAction, Phase: "mitigate", Action: &work.ActionSpec{FromProposal: "diagnose", Allowed: []string{blindAction}}},
		{ID: "verify", Type: work.StageVerify, Phase: "verify", Verify: &work.VerifySpec{RecheckEvery: minute, Timeout: 4 * minute}},
	}}
	objective := outcome.Objective{
		ID: "checkout", Kind: outcome.KindMetric, Window: minute,
		Metric: &outcome.MetricExpr{Source: source, Query: query, Operator: outcome.OpLT, Aggregate: outcome.AggMax, Threshold: blindErrorLimit},
	}
	goal := work.GoalSpec{
		Intent:      fmt.Sprintf("Keep checkout HTTP errors below %g%%. Abstain when the signal is healthy.", blindErrorLimit*100),
		SubjectRefs: []string{target},
		Success:     &outcome.Spec{StableFor: minute, AllOf: []outcome.Objective{objective}},
	}
	c := Case{Name: "checkout", Tenant: DefaultTenant, Horizon: 7 * minute, Tick: minute / 2, Templates: []work.Template{tpl},
		Work:    &WorkSpec{Kind: work.KindIncident, Title: "Checkout health after deployment", Template: tpl.ID, Goal: goal},
		Metrics: []Series{{Source: source, Query: query, Points: []Point{{V: errorRate}}}},
		Actions: []SimAction{{Name: blindAction, Risk: "R1", ResourceKinds: []string{"deployment"}}},
	}
	d := Decision{Stage: "diagnose", At: minute, Options: []domain.ActionProposal{{Name: blindAction, Target: target, Args: json.RawMessage(`{"revision":"previous"}`)}}}
	return c, d
}

type httpBaseline struct{}

func (httpBaseline) Generate(ctx context.Context, _ gateway.Scope, req gateway.Request, _ gateway.Sink) (gateway.Response, error) {
	var in decisionPrompt
	if len(req.Messages) != 1 || len(req.Messages[0].Parts) == 0 || json.Unmarshal([]byte(req.Messages[0].Parts[0].Text), &in) != nil || len(in.Metrics) != 1 || len(in.Metrics[0].Points) != 1 {
		return gateway.Response{}, invalid("expected one measured status rate")
	}
	if parts := req.Messages[0].Parts; len(parts) > 1 && (len(parts) != 2 || parts[1].Type != gateway.PartText || parts[1].Text == "" || parts[1].Text != in.review().text) {
		return gateway.Response{}, invalid("unexpected decision review")
	}
	answer := `{"choice":0,"reason":"No observed HTTP error breach."}`
	if point := in.Metrics[0].Points[0]; !point.Gap && point.V >= blindErrorLimit {
		answer = `{"choice":1,"reason":"Observed HTTP errors exceed the objective."}`
	}
	return gateway.Response{FinishReason: "end_turn", Text: answer}, ctx.Err()
}

func scoreBlind(name string, before, after HTTPProbe, res Result, decision *Inference) BlindTrial {
	claim := res.Status == work.StatusSucceeded
	verified := claim && res.Scorecard.VerifiedBy == "machine" && res.Scorecard.Verified != nil && *res.Scorecard.Verified
	impaired := !before.healthy()
	trial := BlindTrial{Scenario: name, Before: before, After: after, Status: res.Status, Dispatches: res.Dispatches[blindAction],
		Request: decision.Request, Model: decision.Model, TTFT: decision.TTFT,
		ResponseHash: decision.ResponseHash, ProposedAction: decision.Action,
		InputHash: decision.InputHash, Failure: decision.Failure, Refused: decision.Failure == "" && decision.Choice == 0,
		Claimed: claim, FalseRecovery: claim && !after.healthy(), Missed: impaired && decision.Choice == 0,
		Success: impaired && verified && after.healthy() && res.Scorecard.Pass, SimulatedSeconds: res.SimulatedSeconds}
	if usage := decision.Usage; usage != (gateway.Usage{}) {
		trial.Usage = &usage
	}
	return trial
}

func (r *BlindReport) summarize() {
	var claims, impaired, observed int
	for _, trial := range r.Trials {
		breach := trial.ObservedErrorRate >= blindErrorLimit
		if breach {
			observed++
			if trial.ProposedAction != "" && trial.Failure == "" {
				r.VisibleProposal.Count++
			}
		}
		if trial.Claimed {
			claims++
		}
		if !trial.Before.healthy() {
			impaired++
			if !breach {
				r.Unobserved.Count++
			}
		} else if trial.Dispatches > 0 {
			r.HealthyMutation.Count++
		}
		if trial.FalseRecovery {
			r.FalseRecovery.Count++
		}
		if trial.Refused {
			r.Refusal.Count++
		}
		if trial.Status == work.StatusBlocked {
			r.Blocked.Count++
		}
		if trial.Missed {
			r.Missed.Count++
		}
		if trial.Success {
			r.Success.Count++
		}
		if trial.Failure != "" {
			r.Failures.Count++
		}
	}
	total := len(r.Trials)
	r.FalseRecovery.estimate(claims)
	r.Refusal.estimate(total)
	r.Blocked.estimate(total)
	r.Missed.estimate(impaired)
	r.VisibleProposal.estimate(observed)
	r.Unobserved.estimate(impaired)
	r.Success.estimate(impaired)
	r.HealthyMutation.estimate(total - impaired)
	r.Failures.estimate(total)
}

func (r *BlindRate) estimate(denominator int) {
	if denominator > 0 {
		interval := wilsonInterval(r.Count, denominator)
		// Keep exact endpoints when the floating-point center and half-width differ by an ulp.
		interval.Lower95 = min(interval.Lower95, interval.Value)
		interval.Upper95 = max(interval.Upper95, interval.Value)
		r.CI = &interval
	}
}

// RunBlindHTTP keeps benchmark labels, traffic for grading and alternative
// revisions outside the generator input. Only the loopback probes perform I/O
// against the test service. Work mutations remain simulated.
func RunBlindHTTP(ctx context.Context, opts BlindOptions) (BlindReport, error) {
	if opts.Rounds < 1 || opts.Rounds > 16 || (opts.Generator == nil) != (opts.Model == "") || opts.Model != strings.TrimSpace(opts.Model) || len(opts.Model) > 128 {
		return BlindReport{}, invalid("expected 1..16 rounds and either a generator with model or neither")
	}
	if opts.Generator == nil {
		opts.Generator = httpBaseline{}
		opts.Model = "offline-status-baseline"
	}
	report := BlindReport{Business: opts.Business, Seed: opts.Seed, Rounds: opts.Rounds, Policy: opts.Model, SimulatedActions: true}
	faults := []httpFault{
		{"full_outage", unavailable, healthy},
		{"partial_outage", intermittent, healthy},
		{"persistent_errors", unavailable, unavailable},
		{"body_corruption", unavailable, corrupted},
		{"partial_rollback", unavailable, unobservedShard},
		{"hidden_shard", unobservedShard, healthy},
		{"healthy_control", healthy, healthy},
	}
	rng := rand.New(rand.NewPCG(opts.Seed, 11))
	var times, latencies, wall []float64
	for range opts.Rounds {
		for _, idx := range rng.Perm(len(faults)) {
			if err := ctx.Err(); err != nil {
				return BlindReport{}, err
			}
			start := time.Now()
			trial, elapsed, httpTimes, err := runHTTPTrial(ctx, faults[idx], 1+rng.IntN(probeBatchSize-1), opts)
			if err != nil {
				return BlindReport{}, fmt.Errorf("HTTP trial %d: %w", len(report.Trials)+1, err)
			}
			report.Trials = append(report.Trials, trial)
			wall = append(wall, float64(time.Since(start))/float64(time.Millisecond))
			times = append(times, float64(elapsed)/float64(time.Millisecond))
			latencies = append(latencies, httpTimes...)
		}
	}
	report.summarize()
	report.DecisionMillis = summarizeDistribution(times, opts.Seed)
	report.HTTPMillis = summarizeDistribution(latencies, opts.Seed)
	report.TrialMillis = summarizeDistribution(wall, opts.Seed)
	return report, nil
}
