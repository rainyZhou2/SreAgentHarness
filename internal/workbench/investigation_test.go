package workbench

import "testing"

func TestLiveComparisonStageOrder(t *testing.T) {
	cases, err := LoadCases("../../bench/scenarios/ttft-multi-turn.json")
	if err != nil {
		t.Fatal(err)
	}
	d, err := LoadDecision("../../bench/variants/ttft-multi-turn.json")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = d.steps(cases[0]); err != nil {
		t.Fatal(err)
	}
	for _, step := range []Investigation{{Stage: "triage", At: d.At}, {Stage: "missing", At: d.At / 2}, {Stage: "triage", At: 0}} {
		d.Investigations = []Investigation{step}
		if _, err = d.steps(cases[0]); err == nil {
			t.Fatalf("accepted invalid step %+v", step)
		}
	}
}
