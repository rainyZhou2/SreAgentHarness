package orchestration

import (
	"encoding/json"
	"testing"

	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/work"
)

func TestProposalPreservesRunAndLiteralArguments(t *testing.T) {
	h := newHarness(t, domain.RiskR2)
	w := h.create("mitigate", nil)
	h.settle(w.ID, work.StatusActive)
	h.runs.finishAll(map[string]any{"answer": "rollback", "proposed_action": map[string]any{"name": "deployment.rollback", "target": "deployment://prod/checkout", "args": map[string]any{"to": "${subject}", "id": 9007199254740993}}}, true)
	h.settle(w.ID, work.StatusWaiting)
	acts, err := h.store.ListActions(h.ctx, "t1", w.ID)
	if err != nil || len(acts) != 1 {
		t.Fatalf("%v %+v", err, acts)
	}
	var args struct {
		To string
		ID int64
	}
	if json.Unmarshal(acts[0].Args, &args) != nil || args.To != "${subject}" || args.ID != 9007199254740993 || acts[0].RunID != h.runs.order[0] {
		t.Fatalf("run=%q args=%s", acts[0].RunID, acts[0].Args)
	}
}
