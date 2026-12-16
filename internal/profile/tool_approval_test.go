package profile

import (
	"testing"

	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/policy"
	"go-sre-harness/internal/tools"
)

func TestTurnToolReviewCanOnlyTighten(t *testing.T) {
	base := Unrestricted()
	base.minApprovals = map[string]int{"protected": 2}
	gate := policy.Guarded(policy.Engine{Environment: "staging", AllowR1WithoutApproval: true})
	for _, tc := range []struct {
		name  string
		mode  domain.ToolApprovalMode
		tool  tools.Descriptor
		want  policy.Verdict
		count int
	}{
		{"ask before read", "ask", tools.Descriptor{Name: "metrics", Risk: "R0"}, policy.RequireApproval, 1},
		{"routine read", "auto", tools.Descriptor{Name: "metrics", Risk: "R0", Source: "native"}, policy.Allow, 0},
		{"internet", "auto", tools.Descriptor{Name: "web.fetch", Risk: "R0"}, policy.RequireApproval, 1},
		{"extension", "auto", tools.Descriptor{Name: "lookup", Risk: "R0", Source: "mcp:prod"}, policy.RequireApproval, 1},
		{"sandbox", "auto", tools.Descriptor{Name: domain.SandboxExecToolName, Risk: "R0"}, policy.RequireApproval, 1},
		{"untrusted", "auto", tools.Descriptor{Name: "input", Risk: "R0", Trust: "T4"}, policy.RequireApproval, 1},
		{"low risk", "auto", tools.Descriptor{Name: "write", Risk: "R1"}, policy.RequireApproval, 1},
		{"no extra prompt", "full", tools.Descriptor{Name: "web.fetch", Risk: "R0", Trust: "T4"}, policy.Allow, 0},
		{"required by profile", "full", tools.Descriptor{Name: "protected", Risk: "R0"}, policy.RequireApproval, 2},
		{"required by server", "full", tools.Descriptor{Name: "write", Risk: "R2"}, policy.RequireApproval, 1},
		{"forbidden", "full", tools.Descriptor{Name: "delete", Risk: "R3"}, policy.Deny, 0},
		{"unknown stored mode", "unexpected", tools.Descriptor{Name: "metrics", Risk: "R0"}, policy.RequireApproval, 1},
		{"old client", "", tools.Descriptor{Name: "web.fetch", Risk: "R0"}, policy.Allow, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := base.WithToolApproval(&domain.GoalContext{ToolApprovalMode: tc.mode})
			d, _ := r.Decide(gate, tc.tool.Name, &tc.tool, nil)
			if d.Verdict != tc.want || d.RequiredApprovals != tc.count || base.toolApprovalMode != "" {
				t.Fatalf("decision %+v, original profile mode %q", d, base.toolApprovalMode)
			}
		})
	}
}
