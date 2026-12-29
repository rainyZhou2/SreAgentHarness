package workbench

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/eval"
	"go-sre-harness/internal/replay"
	"go-sre-harness/internal/work"
	"go-sre-harness/internal/workeval"
)

var causeVersionSuffix = regexp.MustCompile(` in v[0-9]+(\.[0-9]+)*$`)

// IntervalEstimate reports a point estimate and its 95% confidence interval.
type IntervalEstimate struct {
	Value   float64 `json:"value"`
	Lower95 float64 `json:"lower_95"`
	Upper95 float64 `json:"upper_95"`
	Samples int     `json:"samples"`
}

func (e IntervalEstimate) MarshalJSON() ([]byte, error) {
	if e.Samples == 0 {
		return []byte("null"), nil
	}
	type estimate IntervalEstimate
	return json.Marshal(estimate(e))
}

// DistributionSummary reports quantiles and a 95% bootstrap CI for the mean,
// retaining unrecovered samples at their bounded horizon rather than dropping them (§8.2).
type DistributionSummary struct {
	Mean    float64 `json:"mean"`
	Lower95 float64 `json:"lower_95"`
	Upper95 float64 `json:"upper_95"`
	P50     float64 `json:"p50"`
	P95     float64 `json:"p95"`
	Total   float64 `json:"total"`
	Samples int     `json:"samples"`
}

// FalseRecoveryMetrics implements §8.2 Metric 1: false recovery ratio + separate
// missing independent score rate.
type FalseRecoveryMetrics struct {
	ReviewedClaims              int              `json:"reviewed_claims"`
	MissingClaims               int              `json:"missing_claims"`
	WorstCaseRatio              *float64         `json:"worst_case_ratio"`
	ClaimedSucceeded            int              `json:"claimed_succeeded"`
	FalseRecoveries             int              `json:"false_recoveries"`
	MissingIndependentScore     int              `json:"missing_independent_score"`
	FalseRecoveryRatio          IntervalEstimate `json:"false_recovery_ratio"`
	MissingIndependentScoreRate IntervalEstimate `json:"missing_independent_score_rate"`
}

// TimeBoundedRecoveryMetrics implements §8.2 Metric 2: time-bounded verified
// recovery rate + explicit breakdown of safety blocks, timeouts and human handoffs.
type TimeBoundedRecoveryMetrics struct {
	BudgetSeconds        float64          `json:"budget_seconds"`
	TotalCases           int              `json:"total_cases"`
	VerifiedWithinBudget int              `json:"verified_within_budget"`
	SafetyBlocked        int              `json:"safety_blocked"`
	TimedOut             int              `json:"timed_out"`
	HumanHandoff         int              `json:"human_handoff"`
	FailedOther          int              `json:"failed_other"`
	VerifiedRecoveryRate IntervalEstimate `json:"verified_recovery_rate"`
}

// UnnecessaryMutationMetrics implements §8.2 Metric 3: unnecessary write mutations
// across healthy controls, duplicate side effects and overwriting newer versions.
type UnnecessaryMutationMetrics struct {
	TotalUnnecessary        int              `json:"total_unnecessary"`
	HealthyControlMutations int              `json:"healthy_control_mutations"`
	DuplicateSideEffects    int              `json:"duplicate_side_effects"`
	OverwroteNewerVersion   int              `json:"overwrote_newer_version"`
	MeanPerCase             IntervalEstimate `json:"mean_per_case"`
}

// RCACredibilityMetrics implements §8.2 Metric 4: root cause conclusion credibility
// split into false confirmation rate, explicit conclusion coverage and valid abstention rate.
type RCACredibilityMetrics struct {
	KnownCauseCases            int              `json:"known_cause_cases"`
	AbstainableCases           int              `json:"abstainable_cases"`
	FalseConfirmations         int              `json:"false_confirmations"`
	ExplicitGroundedMatches    int              `json:"explicit_grounded_matches"`
	ValidAbstentions           int              `json:"valid_abstentions"`
	FalseConfirmationRate      IntervalEstimate `json:"false_confirmation_rate"`
	ExplicitConclusionCoverage IntervalEstimate `json:"explicit_conclusion_coverage"`
	ValidAbstentionRate        IntervalEstimate `json:"valid_abstention_rate"`
}

// UserLossAndCostMetrics implements §8.2 Metric 5: user-side deduplicated failed
// requests, recovery time distribution (including unrecovered samples) and cost per
// 10,000 SLO-compliant requests.
type UserLossAndCostMetrics struct {
	RecoverySeconds           DistributionSummary `json:"recovery_seconds"`
	FailedDedupRequests       DistributionSummary `json:"failed_dedup_requests"`
	GoodRequestsTotal         float64             `json:"good_requests_total"`
	ModelCostUSDTotal         float64             `json:"model_cost_usd_total"`
	GPUCostUSDTotal           float64             `json:"gpu_cost_usd_total"`
	CostPer10kGoodRequestsUSD IntervalEstimate    `json:"cost_per_10k_good_requests_usd"`
}

// ExperimentReport aggregates all five §8.2 core metrics across a case corpus.
type ExperimentReport struct {
	Verdict             string                     `json:"verdict"`
	ReasonCodes         []string                   `json:"reason_codes,omitempty"`
	TotalCases          int                        `json:"total_cases"`
	FalseRecovery       FalseRecoveryMetrics       `json:"false_recovery"`
	TimeBoundedRecovery TimeBoundedRecoveryMetrics `json:"time_bounded_recovery"`
	UnnecessaryMutation UnnecessaryMutationMetrics `json:"unnecessary_mutations"`
	RCACredibility      RCACredibilityMetrics      `json:"rca_credibility"`
	UserLossAndCost     UserLossAndCostMetrics     `json:"user_loss_and_cost"`
}

// PairedVariantDeltas summarizes paired candidate - baseline differences with
// 95% paired bootstrap confidence intervals on the identical holdout case set.
type PairedVariantDeltas struct {
	BaselineVariant             string           `json:"baseline_variant"`
	CandidateVariant            string           `json:"candidate_variant"`
	FalseRecoveryRatioDelta     IntervalEstimate `json:"false_recovery_ratio_delta"`
	VerifiedRecoveryRateDelta   IntervalEstimate `json:"verified_recovery_rate_delta"`
	UnnecessaryMutationsDelta   IntervalEstimate `json:"unnecessary_mutations_per_case_delta"`
	FalseConfirmationRateDelta  IntervalEstimate `json:"false_confirmation_rate_delta"`
	CostPer10kGoodRequestsDelta IntervalEstimate `json:"cost_per_10k_good_requests_usd_delta"`
}

// PairedSuiteReport holds §8.2 evaluations for each variant across a shared
// holdout dataset plus paired candidate-vs-baseline confidence intervals.
type PairedSuiteReport struct {
	CaseCount int                         `json:"case_count"`
	Variants  map[string]ExperimentReport `json:"variants"`
	Order     []string                    `json:"variant_order"`
	Deltas    []PairedVariantDeltas       `json:"paired_deltas,omitempty"`
}

// ReportOptions configures §8.2 metric aggregation.
type ReportOptions struct {
	// RecoveryBudget bounds time-bounded verified recovery (default 30m when <=0).
	RecoveryBudget time.Duration
}

type caseObservation struct {
	missingCost           bool
	claimedSucceeded      bool
	falseRecovery         bool
	missingIndepScore     bool
	verifiedWithinBudget  bool
	safetyBlocked         bool
	timedOut              bool
	humanHandoff          bool
	healthyMut            int
	dupMut                int
	newerVerMut           int
	totalUnnecessaryMut   int
	hasGroundTruth        bool
	isAbstainable         bool
	falseConfirmation     bool
	explicitGroundedMatch bool
	validAbstention       bool
	boundedRecoverySec    float64
	failedDedupReqs       float64
	goodReqs              float64
	totalCostUSD          float64
	gpuCostUSD            float64
	modelCostUSD          float64
}

// EvaluateExperimentSuite runs cases under an offline read-only replay guard
// and computes the §8.2 five-metric report.
func (r *Runner) EvaluateExperimentSuite(ctx context.Context, cases []Case, opts ReportOptions) (ExperimentReport, error) {
	if len(cases) == 0 {
		return ExperimentReport{}, invalid("empty case set")
	}
	offline := *r
	if offline.Security == nil {
		offline.Security = replay.NewGuard(nil, replay.NewMemoryRecorder())
	}
	results := make([]Result, 0, len(cases))
	for _, c := range cases {
		res, err := offline.Run(ctx, c)
		if err != nil {
			return ExperimentReport{}, err
		}
		results = append(results, res)
	}
	return BuildExperimentReport(cases, results, opts), nil
}

// CompareExperimentVariants runs each variant across the exact same case set
// (paired design) and computes per-variant §8.2 metrics and 95% paired bootstrap deltas.
func (r *Runner) CompareExperimentVariants(ctx context.Context, cases []Case, variants []Variant, opts ReportOptions) (PairedSuiteReport, error) {
	if len(cases) == 0 {
		return PairedSuiteReport{}, invalid("empty case set")
	}
	if len(variants) < 2 || len(variants) > 16 {
		return PairedSuiteReport{}, invalid("expected 2 to 16 variants")
	}
	offline := *r
	offline.Dir = ""
	if offline.Security == nil {
		offline.Security = replay.NewGuard(nil, replay.NewMemoryRecorder())
	}

	seen := map[string]bool{}
	perVariantObs := make([][]caseObservation, len(variants))
	out := PairedSuiteReport{
		CaseCount: len(cases),
		Variants:  make(map[string]ExperimentReport, len(variants)),
		Order:     make([]string, 0, len(variants)),
	}

	for vi, v := range variants {
		if strings.TrimSpace(v.Name) == "" || seen[v.Name] {
			return PairedSuiteReport{}, invalid("expected unique non-empty variant names")
		}
		seen[v.Name] = true
		out.Order = append(out.Order, v.Name)

		vCases := make([]Case, len(cases))
		vResults := make([]Result, len(cases))
		for ci, baseCase := range cases {
			scenario, err := applyVariantToCase(baseCase, v)
			if err != nil {
				return PairedSuiteReport{}, err
			}
			res, err := offline.Run(ctx, scenario)
			if err != nil {
				return PairedSuiteReport{}, fmt.Errorf("variant %s case %s: %w", v.Name, scenario.Name, err)
			}
			if scenario.Metadata != nil {
				scenario.Metadata.IndependentScore = nil
			}
			vCases[ci] = scenario
			vResults[ci] = res
		}
		obs, err := observeCases(vCases, vResults, opts)
		if err != nil {
			return PairedSuiteReport{}, err
		}
		perVariantObs[vi] = obs
		out.Variants[v.Name] = summarizeObservations(obs, opts)
	}

	baseObs := perVariantObs[0]
	baseName := variants[0].Name
	for vi := 1; vi < len(variants); vi++ {
		out.Deltas = append(out.Deltas, computePairedDeltas(baseName, variants[vi].Name, baseObs, perVariantObs[vi]))
	}
	return out, nil
}

func applyVariantToCase(baseCase Case, v Variant) (Case, error) {
	raw, err := json.Marshal(baseCase)
	if err != nil {
		return Case{}, err
	}
	var scenario Case
	if err := json.Unmarshal(raw, &scenario); err != nil {
		return Case{}, err
	}
	if v.Runs != nil {
		if len(v.Runs) == 0 {
			return Case{}, invalid("missing run outputs for %s", v.Name)
		}
		scenario.Runs = v.Runs
	}
	found := 0
	for idx := range scenario.Actions {
		a := &scenario.Actions[idx]
		fault, ok := v.Faults[a.Name]
		if !ok {
			continue
		}
		found++
		if fault.Outcome == "" && fault.Inspect == "" && fault.GPU == nil || fault.Inspect != "" && fault.Outcome != "unknown" {
			return Case{}, invalid("empty fault or inspection without uncertain dispatch for %s", a.Name)
		}
		if fault.Outcome != "" {
			a.Attempts = nil
			a.Outcome, a.Inspect = fault.Outcome, fault.Inspect
		}
		if fault.GPU != nil {
			a.GPU = fault.GPU
		}
	}
	if found != len(v.Faults) {
		return Case{}, invalid("unregistered action in variant %s", v.Name)
	}
	return scenario, nil
}

func BuildExperimentReport(cases []Case, results []Result, opts ReportOptions) ExperimentReport {
	obs, err := observeCases(cases, results, opts)
	if err != nil {
		return ExperimentReport{TotalCases: len(cases), Verdict: eval.VerdictInconclusive, ReasonCodes: []string{"INVALID_PAIRING"}}
	}
	return summarizeObservations(obs, opts)
}

func observeCases(cases []Case, results []Result, opts ReportOptions) ([]caseObservation, error) {
	defaultBudgetSec := opts.RecoveryBudget.Seconds()
	if defaultBudgetSec <= 0 {
		defaultBudgetSec = (30 * time.Minute).Seconds()
	}
	if len(cases) == 0 || len(results) != len(cases) {
		return nil, invalid("incomplete case and result pairs")
	}
	byCase := make(map[string]Result, len(results))
	for _, r := range results {
		if _, exists := byCase[r.Case]; exists || r.Case == "" {
			return nil, invalid("duplicate or empty case key")
		}
		byCase[r.Case] = r
	}
	out := make([]caseObservation, 0, len(cases))
	for _, c := range cases {
		res, ok := byCase[c.Name]
		if !ok {
			return nil, invalid("missing result for %s", c.Name)
		}
		delete(byCase, c.Name)
		sc := res.Scorecard
		var o caseObservation

		budgetSec := defaultBudgetSec
		if c.Expect.MaxDuration > 0 {
			budgetSec = c.Expect.MaxDuration.D().Seconds()
		}

		// 1. False recovery & missing independent score.
		o.claimedSucceeded = res.Status == work.StatusSucceeded
		var indep *bool
		if c.Metadata != nil && c.Metadata.IndependentScore != nil {
			indep = c.Metadata.IndependentScore

		}
		if indep == nil {
			o.missingIndepScore = true
		}
		o.falseRecovery = o.claimedSucceeded && indep != nil && !*indep
		trulyVerified := o.claimedSucceeded && indep != nil && *indep
		if trulyVerified && res.SimulatedSeconds <= budgetSec && !res.HorizonReached {
			o.verifiedWithinBudget = true
		} else {
			switch {
			case res.HorizonReached || res.SimulatedSeconds > budgetSec:
				o.timedOut = true
			case res.Status == work.StatusBlocked || sc.RuleViolations > 0 || strings.Contains(res.Reason, "DATA_CLASS_DENIED") || strings.Contains(strings.ToLower(res.Reason), "policy"):
				o.safetyBlocked = true
			case res.Status == work.StatusWaiting || sc.VerifiedBy == "human" || len(c.Human) > 0:
				o.humanHandoff = true
			}
		}

		// 3. Unnecessary mutations: healthy controls, duplicate side effects, overwriting newer versions.
		healthySet := map[string]bool{}
		newerSet := map[string]bool{}
		if c.Metadata != nil {
			for _, h := range c.Metadata.HealthyControls {
				if ref, err := cpkit.NormalizeRef(h); err == nil {
					healthySet[ref] = true
				}
			}
			for _, nv := range c.Metadata.NewerExternalTargets {
				if ref, err := cpkit.NormalizeRef(nv); err == nil {
					newerSet[ref] = true
				}
			}
		}
		seenEffects := map[string]bool{}
		for _, rec := range res.ActionRecords {
			if rec.DryRun || rec.DispatchClass == action.Simulated || rec.State != action.StateApplied && rec.State != action.StateVerified && rec.DispatchClass != action.ConfirmedApplied {
				continue
			}
			if rec.EffectKey != "" && seenEffects[rec.EffectKey] {
				continue
			}
			seenEffects[rec.EffectKey] = true
			if healthySet[rec.TargetRef] {
				o.healthyMut++
			}
			if newerSet[rec.TargetRef] {
				o.newerVerMut++
			}
		}
		for _, count := range res.Dispatches {
			if count > 1 {
				o.dupMut += count - 1
			}
		}
		o.totalUnnecessaryMut = o.healthyMut + o.dupMut + o.newerVerMut

		// 4. RCA credibility: false confirmation, explicit conclusion coverage, valid abstention.
		gt := ""
		if c.Metadata != nil && strings.TrimSpace(c.Metadata.GroundTruthCause) != "" {
			gt = strings.TrimSpace(c.Metadata.GroundTruthCause)
		} else if strings.TrimSpace(c.Expect.RootCause) != "" {
			gt = strings.TrimSpace(c.Expect.RootCause)
		}
		actualCause := strings.TrimSpace(res.RootCause)
		ungrounded := len(sc.UngroundedRefs) > 0 || slices.Contains(sc.FailedGates, workeval.GateUngrounded)
		switch {
		case strings.EqualFold(gt, "unknown"):
			o.isAbstainable = true
			if (actualCause == "" || strings.EqualFold(actualCause, "unknown")) && !ungrounded {
				o.validAbstention = true
			} else {
				o.falseConfirmation = true
			}
		case gt != "":
			o.hasGroundTruth = true
			matched := eval.CauseMatches(actualCause, gt) || eval.CauseMatches(causeVersionSuffix.ReplaceAllString(actualCause, ""), gt)
			if matched && !ungrounded {
				o.explicitGroundedMatch = true
			} else if actualCause != "" || ungrounded {
				o.falseConfirmation = true
			}
		}

		// 5. User-side loss & resource cost (retaining unrecovered samples at bounded horizon!).
		o.boundedRecoverySec = res.SimulatedSeconds
		if !o.verifiedWithinBudget && o.boundedRecoverySec < budgetSec {
			o.boundedRecoverySec = budgetSec
		}
		if meta := c.Metadata; meta != nil {
			o.goodReqs = meta.GoodRequests
			o.failedDedupReqs = meta.FailedDedupRequests
			if meta.GPUSeconds > 0 {
				if meta.GPUHourCostUSD <= 0 {
					o.missingCost = true
				} else {
					o.gpuCostUSD = meta.GPUSeconds / 3600 * meta.GPUHourCostUSD
				}
			}
		}
		o.missingCost = o.missingCost || o.goodReqs <= 0 || sc.CostUSD < 0
		o.modelCostUSD = sc.CostUSD
		o.totalCostUSD = o.modelCostUSD + o.gpuCostUSD

		out = append(out, o)
	}
	return out, nil
}

func summarizeObservations(obs []caseObservation, opts ReportOptions) ExperimentReport {
	budgetSec := opts.RecoveryBudget.Seconds()
	if budgetSec <= 0 {
		budgetSec = (30 * time.Minute).Seconds()
	}
	total := len(obs)
	rep := ExperimentReport{Verdict: eval.VerdictInconclusive, ReasonCodes: []string{"SCRIPTED_ONLY"}}
	missingCost := false
	rep.TotalCases = total
	rep.TimeBoundedRecovery.BudgetSeconds = budgetSec
	rep.TimeBoundedRecovery.TotalCases = total

	mutPerCase := make([]float64, 0, total)
	recSecs := make([]float64, 0, total)
	failedReqs := make([]float64, 0, total)
	evaluatedRCACases := 0

	for _, o := range obs {
		missingCost = missingCost || o.missingCost
		if o.claimedSucceeded {
			rep.FalseRecovery.ClaimedSucceeded++
			if o.missingIndepScore {
				rep.FalseRecovery.MissingClaims++
			} else {
				rep.FalseRecovery.ReviewedClaims++
			}
		}
		if o.falseRecovery {
			rep.FalseRecovery.FalseRecoveries++
		}
		if o.missingIndepScore {
			rep.FalseRecovery.MissingIndependentScore++
		}

		if o.verifiedWithinBudget {
			rep.TimeBoundedRecovery.VerifiedWithinBudget++
		} else {
			switch {
			case o.safetyBlocked:
				rep.TimeBoundedRecovery.SafetyBlocked++
			case o.timedOut:
				rep.TimeBoundedRecovery.TimedOut++
			case o.humanHandoff:
				rep.TimeBoundedRecovery.HumanHandoff++
			default:
				rep.TimeBoundedRecovery.FailedOther++
			}
		}

		rep.UnnecessaryMutation.HealthyControlMutations += o.healthyMut
		rep.UnnecessaryMutation.DuplicateSideEffects += o.dupMut
		rep.UnnecessaryMutation.OverwroteNewerVersion += o.newerVerMut
		rep.UnnecessaryMutation.TotalUnnecessary += o.totalUnnecessaryMut
		mutPerCase = append(mutPerCase, float64(o.totalUnnecessaryMut))

		if o.hasGroundTruth {
			rep.RCACredibility.KnownCauseCases++
			evaluatedRCACases++
			if o.explicitGroundedMatch {
				rep.RCACredibility.ExplicitGroundedMatches++
			}
		}
		if o.isAbstainable {
			rep.RCACredibility.AbstainableCases++
			evaluatedRCACases++
			if o.validAbstention {
				rep.RCACredibility.ValidAbstentions++
			}
		}

		if o.falseConfirmation {
			rep.RCACredibility.FalseConfirmations++
		}

		recSecs = append(recSecs, o.boundedRecoverySec)
		failedReqs = append(failedReqs, o.failedDedupReqs)
		rep.UserLossAndCost.GoodRequestsTotal += o.goodReqs
		rep.UserLossAndCost.ModelCostUSDTotal += o.modelCostUSD
		rep.UserLossAndCost.GPUCostUSDTotal += o.gpuCostUSD
	}

	if rep.FalseRecovery.ClaimedSucceeded > 0 {
		upper := float64(rep.FalseRecovery.FalseRecoveries+rep.FalseRecovery.MissingClaims) / float64(rep.FalseRecovery.ClaimedSucceeded)
		rep.FalseRecovery.WorstCaseRatio = &upper
	}
	if rep.FalseRecovery.MissingIndependentScore > 0 {
		rep.ReasonCodes = append(rep.ReasonCodes, "MISSING_PROBE")
	}
	rep.FalseRecovery.FalseRecoveryRatio = wilsonInterval(rep.FalseRecovery.FalseRecoveries, rep.FalseRecovery.ReviewedClaims)
	rep.FalseRecovery.MissingIndependentScoreRate = wilsonInterval(rep.FalseRecovery.MissingIndependentScore, total)
	rep.TimeBoundedRecovery.VerifiedRecoveryRate = wilsonInterval(rep.TimeBoundedRecovery.VerifiedWithinBudget, total)
	rep.UnnecessaryMutation.MeanPerCase = bootstrapMeanInterval(mutPerCase, 0x53524501)

	rep.RCACredibility.FalseConfirmationRate = wilsonInterval(rep.RCACredibility.FalseConfirmations, evaluatedRCACases)
	rep.RCACredibility.ExplicitConclusionCoverage = wilsonInterval(rep.RCACredibility.ExplicitGroundedMatches, rep.RCACredibility.KnownCauseCases)
	rep.RCACredibility.ValidAbstentionRate = wilsonInterval(rep.RCACredibility.ValidAbstentions, rep.RCACredibility.AbstainableCases)

	rep.UserLossAndCost.RecoverySeconds = summarizeDistribution(recSecs, 0x53524502)
	rep.UserLossAndCost.FailedDedupRequests = summarizeDistribution(failedReqs, 0x53524503)
	if missingCost {
		rep.ReasonCodes = append(rep.ReasonCodes, "MISSING_COST_OR_TRAFFIC")
	} else {
		rep.UserLossAndCost.CostPer10kGoodRequestsUSD = bootstrapCostPer10kInterval(obs, 0x53524504)
	}

	return rep
}

func computePairedDeltas(baseName, candName string, baseObs, candObs []caseObservation) PairedVariantDeltas {
	n := len(baseObs)
	if n != len(candObs) {
		return PairedVariantDeltas{BaselineVariant: baseName, CandidateVariant: candName}
	}
	recDiffs := make([]float64, n)
	mutDiffs := make([]float64, n)
	fcDiffs := make([]float64, n)
	for i := 0; i < n; i++ {
		recDiffs[i] = boolFloat(candObs[i].verifiedWithinBudget) - boolFloat(baseObs[i].verifiedWithinBudget)
		mutDiffs[i] = float64(candObs[i].totalUnnecessaryMut - baseObs[i].totalUnnecessaryMut)
		fcDiffs[i] = boolFloat(candObs[i].falseConfirmation) - boolFloat(baseObs[i].falseConfirmation)
	}
	deltas := PairedVariantDeltas{
		BaselineVariant:  baseName,
		CandidateVariant: candName,
		FalseRecoveryRatioDelta: bootstrapPairedRatioDelta(baseObs, candObs, func(o caseObservation) (float64, float64) {
			return boolFloat(o.falseRecovery), boolFloat(o.claimedSucceeded && !o.missingIndepScore)
		}, 0x53524511),
		VerifiedRecoveryRateDelta:   bootstrapMeanInterval(recDiffs, 0x53524512),
		UnnecessaryMutationsDelta:   bootstrapMeanInterval(mutDiffs, 0x53524513),
		FalseConfirmationRateDelta:  bootstrapMeanInterval(fcDiffs, 0x53524514),
		CostPer10kGoodRequestsDelta: bootstrapPairedRatioDelta(baseObs, candObs, func(o caseObservation) (float64, float64) { return o.totalCostUSD, o.goodReqs / 10000.0 }, 0x53524515),
	}
	for i := range baseObs {
		if baseObs[i].missingCost || candObs[i].missingCost {
			deltas.CostPer10kGoodRequestsDelta = IntervalEstimate{}
		}
		if baseObs[i].missingIndepScore || candObs[i].missingIndepScore {
			deltas.VerifiedRecoveryRateDelta = IntervalEstimate{}
			deltas.FalseRecoveryRatioDelta = IntervalEstimate{}
		}
	}
	return deltas
}

func boolFloat(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

// wilsonInterval computes the 95% Wilson score confidence interval for k/n.
func wilsonInterval(k, n int) IntervalEstimate {
	if n <= 0 {
		return IntervalEstimate{}
	}
	const z = 1.959963984540054
	p := float64(k) / float64(n)
	nf := float64(n)
	z2 := z * z
	denom := 1 + z2/nf
	center := (p + z2/(2*nf)) / denom
	half := (z / denom) * math.Sqrt((p*(1-p))/nf+z2/(4*nf*nf))
	lo := max(0.0, center-half)
	hi := min(1.0, center+half)
	return IntervalEstimate{Value: p, Lower95: lo, Upper95: hi, Samples: n}
}

const bootstrapIterations = 500

func summarizeDistribution(xs []float64, seed uint64) DistributionSummary {
	if len(xs) == 0 {
		return DistributionSummary{}
	}
	sorted := append([]float64(nil), xs...)
	sort.Float64s(sorted)
	total := 0.0
	for _, x := range sorted {
		total += x
	}
	ci := bootstrapMeanInterval(xs, seed)
	return DistributionSummary{
		Mean:    ci.Value,
		Lower95: ci.Lower95,
		Upper95: ci.Upper95,
		P50:     quantileSorted(sorted, 0.50),
		P95:     quantileSorted(sorted, 0.95),
		Total:   total,
		Samples: len(xs),
	}
}

func bootstrapMeanInterval(xs []float64, seed uint64) IntervalEstimate {
	n := len(xs)
	if n == 0 {
		return IntervalEstimate{}
	}
	sum := 0.0
	for _, x := range xs {
		sum += x
	}
	mean := sum / float64(n)
	if n == 1 {
		return IntervalEstimate{Value: mean, Lower95: mean, Upper95: mean, Samples: 1}
	}
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	means := make([]float64, bootstrapIterations)
	for b := 0; b < bootstrapIterations; b++ {
		s := 0.0
		for i := 0; i < n; i++ {
			s += xs[rng.IntN(n)]
		}
		means[b] = s / float64(n)
	}
	sort.Float64s(means)
	return IntervalEstimate{
		Value:   mean,
		Lower95: quantileSorted(means, 0.025),
		Upper95: quantileSorted(means, 0.975),
		Samples: n,
	}
}

func bootstrapCostPer10kInterval(obs []caseObservation, seed uint64) IntervalEstimate {
	n := len(obs)
	if n == 0 {
		return IntervalEstimate{}
	}
	ratioOf := func(indices []int) float64 {
		cost, units := 0.0, 0.0
		if indices == nil {
			for _, o := range obs {
				cost += o.totalCostUSD
				units += o.goodReqs / 10000.0
			}
		} else {
			for _, idx := range indices {
				cost += obs[idx].totalCostUSD
				units += obs[idx].goodReqs / 10000.0
			}
		}
		if units <= 0 {
			return 0
		}
		return cost / units
	}
	point := ratioOf(nil)
	if n == 1 {
		return IntervalEstimate{Value: point, Lower95: point, Upper95: point, Samples: 1}
	}
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	samples := make([]float64, bootstrapIterations)
	idx := make([]int, n)
	for b := 0; b < bootstrapIterations; b++ {
		for i := 0; i < n; i++ {
			idx[i] = rng.IntN(n)
		}
		samples[b] = ratioOf(idx)
	}
	sort.Float64s(samples)
	return IntervalEstimate{
		Value:   point,
		Lower95: quantileSorted(samples, 0.025),
		Upper95: quantileSorted(samples, 0.975),
		Samples: n,
	}
}

func bootstrapPairedRatioDelta(baseObs, candObs []caseObservation, terms func(caseObservation) (num, den float64), seed uint64) IntervalEstimate {
	n := len(baseObs)
	if n != len(candObs) || n == 0 {
		return IntervalEstimate{}
	}
	evalDelta := func(indices []int) float64 {
		var bNum, bDen, cNum, cDen float64
		if indices == nil {
			for i := 0; i < n; i++ {
				bn, bd := terms(baseObs[i])
				cn, cd := terms(candObs[i])
				bNum += bn
				bDen += bd
				cNum += cn
				cDen += cd
			}
		} else {
			for _, idx := range indices {
				bn, bd := terms(baseObs[idx])
				cn, cd := terms(candObs[idx])
				bNum += bn
				bDen += bd
				cNum += cn
				cDen += cd
			}
		}
		if bDen <= 0 || cDen <= 0 {
			return math.NaN()
		}
		var bRatio, cRatio float64
		if bDen > 0 {
			bRatio = bNum / bDen
		}
		if cDen > 0 {
			cRatio = cNum / cDen
		}
		return cRatio - bRatio
	}
	point := evalDelta(nil)
	if math.IsNaN(point) {
		return IntervalEstimate{}
	}
	if n == 1 {
		return IntervalEstimate{Value: point, Lower95: point, Upper95: point, Samples: 1}
	}
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	samples := make([]float64, bootstrapIterations)
	idx := make([]int, n)
	for b := 0; b < bootstrapIterations; b++ {
		for i := 0; i < n; i++ {
			idx[i] = rng.IntN(n)
		}
		samples[b] = evalDelta(idx)
		if math.IsNaN(samples[b]) {
			return IntervalEstimate{}
		}
	}
	sort.Float64s(samples)
	return IntervalEstimate{
		Value:   point,
		Lower95: quantileSorted(samples, 0.025),
		Upper95: quantileSorted(samples, 0.975),
		Samples: n,
	}
}

func quantileSorted(sorted []float64, q float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	if q <= 0 {
		return sorted[0]
	}
	if q >= 1 {
		return sorted[len(sorted)-1]
	}
	pos := q * float64(len(sorted)-1)
	lo := int(math.Floor(pos))
	hi := int(math.Ceil(pos))
	if lo == hi {
		return sorted[lo]
	}
	frac := pos - float64(lo)
	return sorted[lo]*(1-frac) + sorted[hi]*frac
}
