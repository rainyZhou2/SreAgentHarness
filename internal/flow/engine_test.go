package flow

import (
	"encoding/json"
	"testing"
)

func approvalFlow() Spec {
	return Spec{Entry: "review", Limits: Limits{MaxSteps: 5, MaxTotalRuns: 3}, Nodes: []Node{{ID: "review", Type: NodeApproval, Next: []Edge{{To: "apply"}}}, {ID: "apply", Type: NodeTool, Tool: "scale", Next: []Edge{{To: "done"}}}, {ID: "done", Type: NodeEnd}}}
}
func TestStepRejectsUnsolicitedResults(t *testing.T) {
	spec := approvalFlow()
	st, err := NewState(spec, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	a, err := Step(spec, st, map[string]NodeResult{"review": {Approved: true}, "apply": {Attempt: 1, Status: "SUCCEEDED"}})
	if err != nil || a.Kind != ActionApproval || st.Nodes["apply"].Status != NodePending {
		t.Fatalf("premature advance: %+v %v", a, err)
	}
	a, err = Step(spec, st, map[string]NodeResult{"review": {Status: "SUCCEEDED"}})
	if err != nil || a.Kind != ActionWait {
		t.Fatalf("implicit approval: %+v %v", a, err)
	}
	a, err = Step(spec, st, map[string]NodeResult{"review": {Approved: true}})
	if err != nil || a.Kind != ActionTool {
		t.Fatalf("explicit approval: %+v %v", a, err)
	}
	a, err = Step(spec, st, map[string]NodeResult{"apply": {Attempt: 1, Status: "UNKNOWN"}})
	if err != nil || a.Kind != ActionWait {
		t.Fatalf("unknown treated as completed: %+v %v", a, err)
	}
}
func FuzzFlowTerminalState(f *testing.F) {
	f.Add(true, "SUCCEEDED")
	f.Add(false, "FAILED")
	f.Fuzz(func(t *testing.T, approved bool, status string) {
		spec := approvalFlow()
		st, err := NewState(spec, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		if a, err := Step(spec, st, nil); err != nil || a.Kind != ActionApproval {
			t.Fatal(a, err)
		}
		a, err := Step(spec, st, map[string]NodeResult{"review": {Approved: approved, Rejected: !approved}})
		if err != nil {
			t.Fatal(err)
		}
		if approved {
			if a.Kind != ActionTool {
				t.Fatal(a)
			}
			a, err = Step(spec, st, map[string]NodeResult{"apply": {Attempt: 1, Status: "SUCCEEDED"}})
			if a.Kind != ActionComplete || err != nil {
				t.Fatal(a, err)
			}
		} else if a.Kind != ActionFail {
			t.Fatal(a)
		}
		before, _ := json.Marshal(st)
		b, err := Step(spec, st, map[string]NodeResult{"review": {Approved: !approved, Rejected: approved}, "apply": {Status: status, Output: "late"}})
		after, _ := json.Marshal(st)
		if err != nil || a.Kind != b.Kind || string(before) != string(after) {
			t.Fatalf("terminal state changed: %s to %s", before, after)
		}
	})
}

func TestStaleChildCannotCommitIntoNextIteration(t *testing.T) {
	spec := approvalFlow()
	st, err := NewState(spec, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	st.Current = "apply"
	st.Nodes["apply"] = &NodeState{Status: NodeRunning, Attempts: 2}
	for _, attempt := range []int{0, 1, 3} {
		a, err := Step(spec, st, map[string]NodeResult{"apply": {Status: "SUCCEEDED", Attempt: attempt}})
		if err != nil || a.Kind != ActionWait {
			t.Fatalf("attempt %d: %+v %v", attempt, a, err)
		}
	}
	a, err := Step(spec, st, map[string]NodeResult{"apply": {Status: "SUCCEEDED", Attempt: 2}})
	if err != nil || a.Kind != ActionComplete {
		t.Fatal(a, err)
	}
}
