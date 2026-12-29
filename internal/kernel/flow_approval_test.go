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

func TestChildKeepsAssignmentScopeWithoutApprovalOverride(t *testing.T) {
	ctx := t.Context()
	w := &Worker{artifacts: artifact.NewMemory()}
	for _, allowed := range [][]string{nil, {"metrics.read"}} {
		parent := goalDoc{Goal: "inspect", Context: &domain.GoalContext{ReadOnly: true, DataClass: "restricted", ToolsRestricted: true, AllowedTools: allowed, Attachments: []string{"private"}}}
		specs, err := w.flowChildren(ctx, domain.Lease{TenantID: "tenant"}, "plan", parent, []flow.ChildSpec{{NodeID: "one", Type: flow.NodeAgent, Tools: []string{"metrics.read", "service.restart"}}})
		if err != nil || len(specs) != 1 {
			t.Fatalf("children=%v err=%v", specs, err)
		}
		var child goalDoc
		if err := w.get(ctx, "tenant", specs[0].GoalRef, &child); err != nil {
			t.Fatal(err)
		}
		gc := child.Context
		if gc == nil || !gc.ReadOnly || gc.DataClass != "restricted" || gc.ToolAllowed("service.restart") || gc.ToolAllowed("metrics.read") != (len(allowed) > 0) || len(gc.Attachments) > 0 {
			t.Fatalf("child scope expanded: %+v", gc)
		}
	}
}
