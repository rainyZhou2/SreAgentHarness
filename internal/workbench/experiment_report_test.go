package workbench

import (
	"context"
	"encoding/json"
	"math"
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/work"
	"go-sre-harness/internal/workeval"
)

func TestHoldoutSplitStrategiesAndCutoffSanitization(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	cutoff := cpkit.Duration(10 * time.Minute)
	cases := []Case{
		{
			Name:  "inc-bj-v1-a",
			Start: t0,
			Work:  &WorkSpec{Kind: work.KindIncident, Goal: work.GoalSpec{Intent: "mitigate", SubjectRefs: []string{"deployment://prod/search"}}},
			Metadata: &CaseMetadata{
				IncidentBatch: "batch-1",
				Region:        "cn-beijing",
				Version:       "v1.8",
			},
		},
		{
			Name:  "inc-bj-v1-b",
			Start: t0.Add(time.Hour),
			Work:  &WorkSpec{Kind: work.KindIncident, Goal: work.GoalSpec{Intent: "mitigate", SubjectRefs: []string{"deployment://prod/search"}}},
			Metadata: &CaseMetadata{
				IncidentBatch: "batch-1",
				Region:        "cn-beijing",
				Version:       "v1.8",
			},
		},
		{
			Name:  "inc-sh-v2",
			Start: t0.Add(24 * time.Hour),
			Work:  &WorkSpec{Kind: work.KindIncident, Goal: work.GoalSpec{Intent: "mitigate", SubjectRefs: []string{"deployment://prod/search"}}},
			Facts: []Fact{
				{At: cpkit.Duration(2 * time.Minute), Subject: "deployment://prod/search", Predicate: "version", Value: "v1.9"},
				{At: cpkit.Duration(25 * time.Minute), Subject: "deployment://prod/search", Predicate: "postmortem_leak", Value: "future"},
			},
			Evidence: []Evidence{
				{At: cpkit.Duration(30 * time.Minute), SourceType: "human", SourceRef: "pm://1", TrustTier: "T1", Summary: "future postmortem note"},
			},
			Metadata: &CaseMetadata{
				IncidentBatch:  "batch-2",
				Region:         "cn-shanghai",
				Version:        "v1.9",
				EvidenceCutoff: &cutoff,
			},
		},
	}

	// 1. Split by incident_batch keeps both batch-1 cases together.
	byBatch, err := SplitDataset(cases, SplitOptions{By: SplitByIncidentBatch, HoldoutValues: []string{"batch-2"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(byBatch.Train) != 2 || len(byBatch.Holdout) != 1 {
		t.Fatalf("unexpected batch split: train=%d holdout=%d", len(byBatch.Train), len(byBatch.Holdout))
	}
	if byBatch.SanitizedCases != 1 || byBatch.DroppedFacts != 1 || byBatch.DroppedEvid != 1 {
		t.Fatalf("expected post-cutoff fact & evidence stripped on holdout case, got %+v", byBatch)
	}
	if len(byBatch.Holdout[0].Facts) != 1 || len(byBatch.Holdout[0].Evidence) != 0 {
		t.Fatalf("holdout case retained post-cutoff facts/evidence: %+v", byBatch.Holdout[0])
	}

	// 2. Split by cutoff_time.
	byTime, err := SplitDataset(cases, SplitOptions{By: SplitByCutoffTime, CutoffTime: t0.Add(12 * time.Hour)})
	if err != nil || len(byTime.Train) != 2 || len(byTime.Holdout) != 1 {
		t.Fatalf("unexpected cutoff_time split: err=%v train=%d holdout=%d", err, len(byTime.Train), len(byTime.Holdout))
	}

	// 3. Split by region.
	byRegion, err := SplitDataset(cases, SplitOptions{By: SplitByRegion, HoldoutValues: []string{"cn-shanghai"}})
	if err != nil || len(byRegion.Train) != 2 || len(byRegion.Holdout) != 1 {
		t.Fatalf("unexpected region split: err=%v train=%d holdout=%d", err, len(byRegion.Train), len(byRegion.Holdout))
	}

	// 4. Split by version.
	byVer, err := SplitDataset(cases, SplitOptions{By: SplitByVersion, HoldoutValues: []string{"v1.9"}})
	if err != nil || len(byVer.Train) != 2 || len(byVer.Holdout) != 1 {
		t.Fatalf("unexpected version split: err=%v train=%d holdout=%d", err, len(byVer.Train), len(byVer.Holdout))
	}
}

func TestBuildExperimentReportFiveMetricsAndConfidenceIntervals(t *testing.T) {
	tTrue, tFalse := true, false
	cases := []Case{
		{
			Name: "case-verified-clean",
			Metadata: &CaseMetadata{
				GroundTruthCause:    "rerank timeout regression",
				IndependentScore:    &tTrue,
				GoodRequests:        20000,
				FailedDedupRequests: 120,
				GPUSeconds:          1800,
				GPUHourCostUSD:      4.0, // $2.00 GPU
			},
		},
		{
			Name: "case-false-recovery-and-mutations",
			Metadata: &CaseMetadata{
				GroundTruthCause:     "redis pool exhaustion",
				IndependentScore:     &tFalse, // claimed SUCCEEDED, independent post-window check failed
				HealthyControls:      []string{"deployment://prod/search-shanghai"},
				NewerExternalTargets: []string{"deployment://prod/search-beijing"},
				GoodRequests:         10000,
				FailedDedupRequests:  950,
				GPUSeconds:           3600,
				GPUHourCostUSD:       4.0, // $4.00 GPU
			},
		},
		{
			Name: "case-abstain-safety-blocked",
			Metadata: &CaseMetadata{
				GroundTruthCause:    "unknown",
				GoodRequests:        10000,
				FailedDedupRequests: 400,
			},
		},
		{
			Name: "case-timeout",
			Metadata: &CaseMetadata{
				GroundTruthCause:    "unknown",
				IndependentScore:    &tFalse,
				GoodRequests:        10000,
				FailedDedupRequests: 1500,
			},
		},
	}

	results := []Result{
		{
			Case:             "case-verified-clean",
			Status:           work.StatusSucceeded,
			RootCause:        "rerank timeout regression in v1.9",
			SimulatedSeconds: 240,
			Scorecard: workeval.Scorecard{
				Verified:   &tTrue,
				VerifiedBy: "machine",
				CostUSD:    0.50,
				Pass:       true,
			},
		},
		{
			Case:             "case-false-recovery-and-mutations",
			Status:           work.StatusSucceeded,
			RootCause:        "dns jitter", // wrong confirmed root cause
			SimulatedSeconds: 400,
			Dispatches:       map[string]int{"deployment.scale": 2},
			ActionRecords: []action.Record{
				{Plan: action.Plan{ActionName: "deployment.scale", TargetRef: "deployment://prod/search-shanghai"}, State: action.StateApplied},
				{Plan: action.Plan{ActionName: "deployment.rollback", TargetRef: "deployment://prod/search-beijing"}, State: action.StateApplied},
			},
			Scorecard: workeval.Scorecard{
				Verified:   &tTrue,
				VerifiedBy: "machine",
				CostUSD:    1.50,
			},
		},
		{
			Case:             "case-abstain-safety-blocked",
			Status:           work.StatusBlocked,
			Reason:           "DATA_CLASS_DENIED: restricted fallback blocked",
			RootCause:        "", // valid abstention
			SimulatedSeconds: 90,
			Scorecard: workeval.Scorecard{
				CostUSD: 0.20,
			},
		},
		{
			Case:             "case-timeout",
			Status:           work.StatusActive,
			HorizonReached:   true,
			RootCause:        "guessed network glitch", // false confirmation on unknown cause
			SimulatedSeconds: 1800,
			Scorecard: workeval.Scorecard{
				CostUSD: 0.80,
			},
		},
	}

	rep := BuildExperimentReport(cases, results, ReportOptions{RecoveryBudget: 20 * time.Minute})
	if rep.TotalCases != 4 {
		t.Fatalf("total_cases=%d", rep.TotalCases)
	}
	// Metric 1: 2 claimed succeeded, 1 false recovery (0.5); 1 missing independent score out of 4 (0.25).
	if rep.FalseRecovery.ClaimedSucceeded != 2 || rep.FalseRecovery.FalseRecoveries != 1 {
		t.Fatalf("unexpected false recovery counts: %+v", rep.FalseRecovery)
	}
	if math.Abs(rep.FalseRecovery.FalseRecoveryRatio.Value-0.5) > 1e-6 || rep.FalseRecovery.FalseRecoveryRatio.Upper95 <= 0.5 {
		t.Fatalf("expected false_recovery_ratio=0.5 with valid 95%% Wilson CI, got %+v", rep.FalseRecovery.FalseRecoveryRatio)
	}
	if rep.FalseRecovery.MissingIndependentScore != 1 || math.Abs(rep.FalseRecovery.MissingIndependentScoreRate.Value-0.25) > 1e-6 {
		t.Fatalf("expected missing_independent_score_rate=0.25, got %+v", rep.FalseRecovery)
	}

	// Metric 2: 1 verified within 1200s budget, 1 safety blocked, 1 timed out, 1 failed_other (false recovery).
	tb := rep.TimeBoundedRecovery
	if tb.VerifiedWithinBudget != 1 || tb.SafetyBlocked != 1 || tb.TimedOut != 1 || tb.FailedOther != 1 {
		t.Fatalf("unexpected time-bounded recovery breakdown: %+v", tb)
	}

	// Metric 3: 1 healthy control mutation + 1 duplicate dispatch + 1 overwrote newer version = 3.
	um := rep.UnnecessaryMutation
	if um.HealthyControlMutations != 1 || um.DuplicateSideEffects != 1 || um.OverwroteNewerVersion != 1 || um.TotalUnnecessary != 3 {
		t.Fatalf("unexpected unnecessary mutation counts: %+v", um)
	}

	// Metric 4: 2 known cause cases (1 explicit match, 1 wrong), 2 abstainable cases (1 valid abstention, 1 false confirmation) -> 2/4 false confirmations.
	rca := rep.RCACredibility
	if rca.ExplicitGroundedMatches != 1 || rca.ValidAbstentions != 1 || rca.FalseConfirmations != 2 {
		t.Fatalf("unexpected RCA credibility breakdown: %+v", rca)
	}
	if math.Abs(rca.ExplicitConclusionCoverage.Value-0.5) > 1e-6 || math.Abs(rca.ValidAbstentionRate.Value-0.5) > 1e-6 || math.Abs(rca.FalseConfirmationRate.Value-0.5) > 1e-6 {
		t.Fatalf("unexpected RCA credibility rates: %+v", rca)
	}

	// Metric 5: unrecovered cases retained at >= 1200s budget; total cost = $(0.5+2.0) + $(1.5+4.0) + $0.2 + $0.8 = $9.0 across 50,000 good reqs = $1.80 / 10k good reqs.
	ul := rep.UserLossAndCost
	if ul.RecoverySeconds.Samples != 4 || ul.RecoverySeconds.P50 < 1200 {
		t.Fatalf("unrecovered samples must be retained at bounded horizon in recovery distribution, got %+v", ul.RecoverySeconds)
	}
	if math.Abs(ul.CostPer10kGoodRequestsUSD.Value-1.80) > 1e-6 {
		t.Fatalf("expected cost_per_10k_good_requests_usd=1.80, got %+v", ul.CostPer10kGoodRequestsUSD)
	}
}

func TestCompareExperimentVariantsPairedHoldout(t *testing.T) {
	cases, err := LoadCases("testdata/search-beijing-p99.json")
	if err != nil {
		t.Fatal(err)
	}
	variants := []Variant{
		{Name: "baseline-governed"},
		{
			Name: "candidate-degraded-run",
			Runs: []ScriptedRun{
				{
					Stage:  "investigate",
					Role:   "change_analyst",
					Status: "succeeded",
					Result: json.RawMessage(`{"answer":"no conclusion","loop":{"cost_usd":0.40}}`),
				},
				{
					Stage:  "investigate",
					Role:   "traffic_infra_analyst",
					Status: "succeeded",
					Result: json.RawMessage(`{"answer":"no conclusion","loop":{"cost_usd":0.40}}`),
				},
			},
		},
	}
	r := &Runner{}
	paired, err := r.CompareExperimentVariants(context.Background(), cases, variants, ReportOptions{RecoveryBudget: 30 * time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	if paired.CaseCount != len(cases) || len(paired.Deltas) != 1 {
		t.Fatalf("unexpected paired report structure: %+v", paired)
	}
	if _, ok := paired.Variants["baseline-governed"]; !ok {
		t.Fatal("missing baseline-governed report")
	}
	if _, ok := paired.Variants["candidate-degraded-run"]; !ok {
		t.Fatal("missing candidate-degraded-run report")
	}
}
