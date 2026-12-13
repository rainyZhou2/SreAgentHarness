package workbench

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/work"
	"go-sre-harness/internal/workeval"
)

const (
	eastRef = "service://prod/chat-east"
	westRef = "service://prod/chat-west"
)

func dualRegionCase(t *testing.T) Case {
	t.Helper()
	cs, err := LoadCases("testdata/dual-region-ttft.json")
	if err != nil {
		t.Fatal(err)
	}
	return cs[0]
}

// runAndLatest runs a case and returns the result plus the latest outcome
// evaluation of its primary Work.
func runAndLatest(t *testing.T, c Case) (Result, outcome.Evaluation, *cpsql.Store) {
	t.Helper()
	dir := t.TempDir()
	res, err := (&Runner{Dir: dir}).Run(context.Background(), c)
	if err != nil {
		t.Fatal(err)
	}
	store, err := cpsql.OpenSQLite(filepath.Join(dir, safeName(c.Name), "cp.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	evals, err := store.ListOutcomes(context.Background(), c.Tenant, res.WorkID, 500)
	if err != nil || len(evals) == 0 {
		t.Fatalf("outcomes: %d %v (result %+v)", len(evals), err, res)
	}
	return res, evals[0], store
}

func objective(t *testing.T, e outcome.Evaluation, id string) outcome.ObjectiveResult {
	t.Helper()
	for _, o := range e.Objectives {
		if o.ID == id {
			return o
		}
	}
	t.Fatalf("objective %s missing in %+v", id, e)
	return outcome.ObjectiveResult{}
}

func TestSameQueryIsIsolatedPerTarget(t *testing.T) {
	res, latest, _ := runAndLatest(t, dualRegionCase(t))
	if res.Status == work.StatusSucceeded || latest.Verdict == outcome.Satisfied {
		t.Fatalf("global goal satisfied while west still fails: status=%s verdict=%s", res.Status, latest.Verdict)
	}
	east, west := objective(t, latest, "east_ttft"), objective(t, latest, "west_ttft")
	if east.Verdict != outcome.Satisfied || east.Value == nil || *east.Value != 0.3 {
		t.Fatalf("east: %+v", east)
	}
	if west.Verdict != outcome.NotSatisfied || west.Value == nil || *west.Value != 1.8 {
		t.Fatalf("west: %+v", west)
	}
	if !strings.Contains(east.EvidenceRef, "chat-east") || !strings.Contains(west.EvidenceRef, "chat-west") {
		t.Fatalf("evidence refs must name their target: %q %q", east.EvidenceRef, west.EvidenceRef)
	}
}

func TestMissingWestTelemetryIsNeverRecovery(t *testing.T) {
	c := dualRegionCase(t)
	c.Actions[0].Metrics = append(c.Actions[0].Metrics, MetricEffect{Source: "prom", Query: "ttft_p95", Target: westRef, V: 0.3, Hold: cpkit.Duration(time.Minute)})
	c.Metrics[1].Points = append(c.Metrics[1].Points, Point{At: cpkit.Duration(time.Minute), Gap: true})
	res, latest, _ := runAndLatest(t, c)
	if res.Status == work.StatusSucceeded || latest.Verdict == outcome.Satisfied {
		t.Fatalf("recovered without west telemetry: status=%s verdict=%s", res.Status, latest.Verdict)
	}
	if west := objective(t, latest, "west_ttft"); west.Verdict != outcome.Inconclusive {
		t.Fatalf("west without data must be inconclusive: %+v", west)
	}
}

func TestReboundAfterHoldIsNotRecovery(t *testing.T) {
	c := dualRegionCase(t)
	c.Actions[0].Metrics = []MetricEffect{
		{Source: "prom", Query: "ttft_p95", Target: eastRef, V: 0.3, Hold: cpkit.Duration(2 * time.Minute)},
		{Source: "prom", Query: "ttft_p95", Target: westRef, V: 0.3},
	}
	res, latest, _ := runAndLatest(t, c)
	if res.Status == work.StatusSucceeded {
		t.Fatalf("east rebounded before the stable window, yet the Work succeeded")
	}
	if east := objective(t, latest, "east_ttft"); east.Verdict != outcome.NotSatisfied || east.Value == nil || *east.Value != 1.2 {
		t.Fatalf("east must return to its natural trajectory after the hold: %+v", east)
	}
}

func TestBothRegionsRecoveredRecordAndReplay(t *testing.T) {
	c := dualRegionCase(t)
	c.Actions[0].Metrics = append(c.Actions[0].Metrics, MetricEffect{Source: "prom", Query: "ttft_p95", Target: westRef, V: 0.4})
	c.Expect.Status = work.StatusSucceeded
	res, latest, store := runAndLatest(t, c)
	if res.Status != work.StatusSucceeded || latest.Verdict != outcome.Satisfied || !res.Passed {
		t.Fatalf("control: status=%s verdict=%s failures=%v", res.Status, latest.Verdict, res.Failures)
	}
	rec, err := Record(context.Background(), store, c.Tenant, res.WorkID)
	if err != nil {
		t.Fatal(err)
	}
	targets := map[string]bool{}
	for _, s := range rec.Metrics {
		if s.Origin != OriginReconstructed || s.Source != "prom" || s.Query != "ttft_p95" {
			t.Fatalf("recorded series: %+v", s)
		}
		targets[s.Target] = true
	}
	if len(rec.Metrics) != 2 || !targets[eastRef] || !targets[westRef] {
		t.Fatalf("recorded series must stay per target: %s", MarshalIndent(rec.Metrics))
	}
	if _, err := ParseCases(MarshalIndent(rec)); err != nil {
		t.Fatalf("round trip: %v", err)
	}
	cmp, err := Replay(context.Background(), &Runner{}, store, &workeval.Evaluator{Ledger: store}, c.Tenant, res.WorkID)
	if err != nil {
		t.Fatal(err)
	}
	if !cmp.Match {
		t.Fatalf("replay diverged: %v failures=%v", cmp.Diffs, cmp.Replay.Failures)
	}
}

func TestLegacyUntargetedSeriesReadByTwoTargetsIsAmbiguous(t *testing.T) {
	c := dualRegionCase(t)
	c.Metrics = []Series{{Source: "prom", Query: "ttft_p95", Points: []Point{{V: 1.8}}}}
	c.Actions[0].Metrics = []MetricEffect{{Source: "prom", Query: "ttft_p95", V: 0.3}}
	if err := c.Normalize(); err != nil {
		t.Fatal(err)
	}
	_, latest, _ := runAndLatest(t, c)
	if latest.Verdict == outcome.Satisfied {
		t.Fatalf("a shared legacy series satisfied two targets")
	}
	var reasons []string
	for _, o := range latest.Objectives {
		reasons = append(reasons, o.Reason)
	}
	if !strings.Contains(strings.Join(reasons, "\n"), "several targets") {
		t.Fatalf("ambiguity not reported: %v", reasons)
	}
}

func TestMetricTargetValidation(t *testing.T) {
	c := dualRegionCase(t)
	c.Metrics = append(c.Metrics, Series{Source: "prom", Query: "ttft_p95", Points: []Point{{V: 1}}})
	if err := c.Normalize(); !errors.Is(err, ErrInvalidCase) || !strings.Contains(err.Error(), "mixes untargeted") {
		t.Fatalf("mixed series: %v", err)
	}
	c = dualRegionCase(t)
	c.Metrics = append(c.Metrics, c.Metrics[0])
	if err := c.Normalize(); !errors.Is(err, ErrInvalidCase) || !strings.Contains(err.Error(), "duplicated") {
		t.Fatalf("duplicate series: %v", err)
	}
	c = dualRegionCase(t)
	c.Metrics[0].Origin = "guessed"
	if err := c.Normalize(); !errors.Is(err, ErrInvalidCase) {
		t.Fatalf("origin: %v", err)
	}
	c = dualRegionCase(t)
	c.Actions[0].Metrics[0].Hold = -1
	if err := c.Normalize(); !errors.Is(err, ErrInvalidCase) {
		t.Fatalf("hold: %v", err)
	}
}

func TestSimSeriesEffectsAndGaps(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	m := newSimMetrics(t0, []Series{{Source: "s", Query: "q", Target: eastRef, Points: []Point{
		{At: 0, V: 1}, {At: cpkit.Duration(10 * time.Minute), Gap: true}, {At: cpkit.Duration(20 * time.Minute), V: 2}}}})
	m.apply(MetricEffect{Source: "s", Query: "q", V: 0.5, Hold: cpkit.Duration(2 * time.Minute)}, eastRef, t0.Add(time.Minute))
	s := m.series[seriesKey{"s", "q", eastRef}]
	for _, tc := range []struct {
		at   time.Duration
		v    float64
		data bool
	}{{0, 1, true}, {time.Minute, 0.5, true}, {2 * time.Minute, 0.5, true}, {3 * time.Minute, 1, true}, {15 * time.Minute, 0, false}, {25 * time.Minute, 2, true}} {
		v, ok := s.at(t0.Add(tc.at))
		if ok != tc.data || (ok && v != tc.v) {
			t.Fatalf("at %s: v=%v ok=%v want %v %v", tc.at, v, ok, tc.v, tc.data)
		}
	}
	if _, _, err := m.lookup("s", "q", westRef); err == nil || !strings.Contains(err.Error(), "target") {
		t.Fatalf("another target must not read east: %v", err)
	}
}
