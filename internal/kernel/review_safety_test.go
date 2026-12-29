package kernel

import (
	"encoding/json"
	"testing"

	"go-sre-harness/internal/artifact"
	"go-sre-harness/internal/cognitive"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/flow"
)

func TestReviewCannotInventCompactedOrPartialBatchEvidence(t *testing.T) {
	ev := conclusionEvidence(cognitive.ReasoningInput{CompactedBefore: 5, Summary: "obs:step3 failed", Observations: []domain.Observation{
		{StepSeq: 6, Tool: "read", Part: 1, Outcome: "ok"}, {StepSeq: 6, Tool: "read", Part: 2, Outcome: "error"},
	}})
	for _, ref := range []string{"obs:step1", "obs:step3", "obs:step4.1", "obs:step6", "obs:step6.2"} {
		if ev[ref].OK {
			t.Errorf("unsupported ref %s", ref)
		}
	}
	if !ev["obs:step6.1"].OK {
		t.Error("successful part lost")
	}
}

func TestFlowChildRetainsAssignmentLimits(t *testing.T) {
	a := artifact.NewMemory()
	w := &Worker{artifacts: a}
	parent := goalDoc{Context: &domain.GoalContext{ToolsRestricted: true, AllowedTools: []string{"read"}, ReadOnly: true, DataClass: "restricted"}}
	children, err := w.flowChildren(t.Context(), domain.Lease{TenantID: "t"}, "f", parent, []flow.ChildSpec{{NodeID: "n", Type: flow.NodeAgent}})
	if err != nil {
		t.Fatal(err)
	}
	data, err := a.Get(t.Context(), "t", children[0].GoalRef)
	if err != nil {
		t.Fatal(err)
	}
	var doc goalDoc
	if err := json.Unmarshal(data, &doc); err != nil {
		t.Fatal(err)
	}
	gc := doc.Context
	if gc == nil || gc.ToolAllowed("write") || !gc.ToolAllowed("read") || !gc.ReadOnly || gc.DataClass != "restricted" {
		t.Fatalf("lost constraints: %+v", gc)
	}
}
func TestCallKeyDoesNotRoundResourceIDs(t *testing.T) {
	if callKey("read", json.RawMessage(`{"id":9007199254740992}`)) == callKey("read", json.RawMessage(`{"id":9007199254740993}`)) {
		t.Fatal("rounded resource ID")
	}
}
