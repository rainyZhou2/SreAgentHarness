package kernel

import (
	"context"
	"testing"

	"go-sre-harness/internal/artifact"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/flow"
)

func TestChildInheritsTurnReviewWithoutCopyingAttachments(t *testing.T) {
	ctx := context.Background()
	w := &Worker{artifacts: artifact.NewMemory()}
	parent := goalDoc{Goal: "inspect", Context: &domain.GoalContext{ToolApprovalMode: domain.ToolApprovalAsk, Attachments: []string{"private"}}}
	specs, err := w.flowChildren(ctx, domain.Lease{TenantID: "t1"}, "plan", parent, []flow.ChildSpec{{NodeID: "one", Type: flow.NodeTool, Tool: "metrics.read"}})
	if err != nil || len(specs) != 1 {
		t.Fatalf("children %v: %v", specs, err)
	}
	var child goalDoc
	if err := w.get(ctx, "t1", specs[0].GoalRef, &child); err != nil {
		t.Fatal(err)
	}
	if child.Context == nil || child.Context.ToolApprovalMode != domain.ToolApprovalAsk || len(child.Context.Attachments) > 0 {
		t.Fatalf("child context %+v", child.Context)
	}
}
