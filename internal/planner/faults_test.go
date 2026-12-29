package planner

import (
	"encoding/json"
	"testing"
)

func TestSimulationDoesNotPassAnUncoveredWriteOrARejection(t *testing.T) {
	spec := compileSpec(t, `{"entry":"q","nodes":[{"id":"q","type":"tool","tool":"prom.query","next":[{"to":"review","when":"input.execute == true"},{"to":"end"}]},{"id":"review","type":"approval","next":[{"to":"restart"}]},{"id":"restart","type":"tool","tool":"k8s.rollout_restart","next":[{"to":"end"}]},{"id":"end","type":"end"}]}`)
	for _, execute := range []bool{false, true} {
		a := Analyze(spec, AnalysisOptions{Tools: catalog, Simulate: true, Inputs: map[string]any{"execute": execute}})
		b, _ := json.Marshal(a.Simulation)
		var result struct {
			Incomplete bool `json:"coverage_incomplete"`
			Faults     []struct {
				Event   string   `json:"event"`
				Node    string   `json:"node_id"`
				Reached bool     `json:"reached"`
				Writes  []string `json:"side_effects"`
			} `json:"faults"`
		}
		if err := json.Unmarshal(b, &result); err != nil {
			t.Fatal(err)
		}
		if result.Incomplete == execute || len(result.Faults) < 3 {
			t.Fatalf("bad coverage: %s", b)
		}
		for _, f := range result.Faults {
			if f.Event == "approval_rejected" && (f.Reached != execute || len(f.Writes) != 0) {
				t.Fatalf("approval bypass: %s", b)
			}
		}
	}
}
