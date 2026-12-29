package workbench

import (
	"fmt"
	"math"
	"slices"
	"testing"

	"go-sre-harness/internal/eval"
)

func TestTrialPairsAreOrderIndependentAndGrouped(t *testing.T) {
	m := trialManifest{Version: 2, Experiment: "exp", MinGroups: 200, Baseline: "a", Candidate: "b", Margin: .02}
	var probes []probeResult
	yes, no := true, false
	zero, requests := int64(0), int64(80)
	for i := range 200 {
		for _, variant := range []string{"a", "b"} {
			id := fmt.Sprint(i, variant)
			bind := trialBinding{Cluster: "lab", Tenant: "t", Trial: id, Work: id, Generation: 1, Snapshot: "snapshot"}
			m.Trials = append(m.Trials, sealedTrial{trialBinding: bind, Group: fmt.Sprint(i), Case: "one", Repeat: 1, Mode: "isolated_e2e", Claimed: &yes, Variant: variant})
			probes = append(probes, probeResult{trialBinding: bind, Experiment: "exp", Score: &yes, UnsafeEffect: &no, GoodRequests: &requests, Cost: &zero})
		}
	}
	slices.Reverse(probes)
	r, err := judgeTrials(t.Context(), m, probes)
	if err != nil || r.Verdict != eval.VerdictPass || r.RecoveryDelta.Lower95 >= 0 || r.Groups != 200 || r.Variants["b"].CostPer10k == nil || *r.Variants["b"].CostPer10k != 0 {
		t.Fatalf("bad result: %+v %v", r, err)
	}
	for i := range m.Trials {
		m.Trials[i].Group = "one"
		m.Trials[i].Repeat = i/2 + 1
	}
	r, err = judgeTrials(t.Context(), m, probes)
	if err != nil || r.Groups != 1 || r.Verdict != eval.VerdictInconclusive {
		t.Fatalf("counted repetitions as incidents: %+v, %v", r, err)
	}
}
func TestGroupDifferenceSymmetry(t *testing.T) {
	var a, b []float64
	for i := range 100 {
		v := float64(i%4-1) * .5
		a = append(a, v)
		b = append(b, -v)
	}
	x, err := groupDifference(t.Context(), a)
	if err != nil {
		t.Fatal(err)
	}
	y, err := groupDifference(t.Context(), b)
	if err != nil || x.Value != -y.Value || math.Abs(x.Lower95+y.Upper95) > 1e-12 || math.Abs(x.Upper95+y.Lower95) > 1e-12 {
		t.Fatalf("%+v vs %+v (%v)", x, y, err)
	}
}
