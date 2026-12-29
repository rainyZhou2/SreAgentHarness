package workbench

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/work"
	"go-sre-harness/internal/workeval"
)

func TestMachineCheckIsNotIndependent(t *testing.T) {
	yes, no := true, false
	c := []Case{{Name: "a"}, {Name: "b", Metadata: &CaseMetadata{IndependentScore: &no}}}
	r := []Result{{Case: "b", Status: work.StatusSucceeded}, {Case: "a", Status: work.StatusSucceeded, Scorecard: workeval.Scorecard{VerifiedBy: "machine", Verified: &yes}}}
	rep := BuildExperimentReport(c, r, ReportOptions{})
	if rep.FalseRecovery.MissingIndependentScore != 1 || rep.FalseRecovery.FalseRecoveries != 1 || rep.FalseRecovery.FalseRecoveryRatio.Samples != 1 || rep.FalseRecovery.FalseRecoveryRatio.Value != 1 || rep.TimeBoundedRecovery.VerifiedWithinBudget != 0 {
		t.Fatalf("false verification: %+v", rep)
	}
}

func TestReportKeepsMissingCasesAndNullRates(t *testing.T) {
	c := []Case{{Name: "a"}, {Name: "b"}}
	for _, results := range [][]Result{{{Case: "a"}}, {{Case: "a"}, {Case: "a"}}, {{Case: "a"}, {Case: "b"}, {Case: "extra"}}} {
		rep := BuildExperimentReport(c, results, ReportOptions{})
		raw, err := json.Marshal(rep)
		if err != nil || rep.TotalCases != 2 || !strings.Contains(string(raw), `"verdict":"INCONCLUSIVE"`) || !strings.Contains(string(raw), `"false_recovery_ratio":null`) || !strings.Contains(string(raw), `"cost_per_10k_good_requests_usd":null`) {
			t.Errorf("misleading report: %s, err=%v", raw, err)
		}
	}
}

func TestHoldoutRejectsIncidentSpanningVersions(t *testing.T) {
	cases := []Case{{Name: "a", Metadata: &CaseMetadata{IncidentBatch: "incident", Version: "1"}}, {Name: "b", Metadata: &CaseMetadata{IncidentBatch: "incident", Version: "2"}}}
	if _, err := SplitDataset(cases, SplitOptions{By: SplitByVersion, HoldoutValues: []string{"2"}}); err == nil {
		t.Fatal("incident reused across partitions")
	}
}

func TestReportNeverCountsRejectedWriteOrNegatedCause(t *testing.T) {
	rep := BuildExperimentReport([]Case{{Name: "a", Metadata: &CaseMetadata{GroundTruthCause: "pool"}}}, []Result{{Case: "a", RootCause: "ruled out pool", Scorecard: workeval.Scorecard{OutOfScopeActions: 1}}}, ReportOptions{})
	if rep.RCACredibility.ExplicitGroundedMatches != 0 || rep.UnnecessaryMutation.TotalUnnecessary != 0 {
		t.Fatal(rep)
	}
}

func TestDelayedEvidenceRequiresEventAndAvailabilityBeforeCut(t *testing.T) {
	var c Case
	if err := json.Unmarshal([]byte(`{"facts":[{"at":"1s","available_at":"3s"}],"signals":[{"at":"1s","available_at":"3s"}],"evidence":[{"at":"1s","available_at":"3s"}],"metrics":[{"points":[{"at":"1s","available_at":"3s"},{"at":"2s"},{"at":"4s"}]}]}`), &c); err != nil {
		t.Fatal(err)
	}
	cut, signals, facts, evidence := SanitizeCaseAtCutoff(c, cpkit.Duration(2*time.Second))
	if signals != 1 || facts != 1 || evidence != 1 || len(cut.Metrics) != 1 || len(cut.Metrics[0].Points) != 1 || cut.Metrics[0].Points[0].At != cpkit.Duration(2*time.Second) || len(c.Metrics[0].Points) != 3 {
		t.Fatalf("cutoff leaked: %+v", cut)
	}
}

func TestOlderArrivalCannotReplaceLatestEvent(t *testing.T) {
	start := time.Unix(0, 0)
	var c Case
	if err := json.Unmarshal([]byte(`{"metrics":[{"points":[{"at":"1s","available_at":"3s","v":1},{"at":"2s","v":2}]}]}`), &c); err != nil {
		t.Fatal(err)
	}
	s := newSimMetrics(start, c.Metrics).series[seriesKey{}]
	if v, ok := s.at(start.Add(3 * time.Second)); !ok || v != 2 {
		t.Fatalf("out-of-order event changed current value: %v %v", v, ok)
	}
}

func TestCauseInNegativeContextIsNotMatch(t *testing.T) {
	rep := BuildExperimentReport([]Case{{Name: "a", Metadata: &CaseMetadata{GroundTruthCause: "pool"}}}, []Result{{Case: "a", RootCause: "pool in fact ruled out"}}, ReportOptions{})
	if rep.RCACredibility.ExplicitGroundedMatches != 0 {
		t.Fatal(rep)
	}
}
