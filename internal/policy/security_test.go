package policy

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/security"
)

func TestUnifiedEvaluatorPreservesToolFloor(t *testing.T) {
	evaluator := UnifiedEvaluator{Gate: RuleEngine{}}
	request := security.Request{Operation: security.ToolExecute, TenantID: "t", Subject: "run:r", Risk: "R3", ResourceRef: "api", InputHash: "sha256:" + strings.Repeat("a", 64), OccurredAt: time.Now(), Attributes: map[string]string{"tool_name": "svc.delete", "tool_version": "1"}, Input: json.RawMessage(`{"service":"api"}`)}
	decision, err := evaluator.Evaluate(context.Background(), request)
	if err != nil || decision.Effect != security.Deny {
		t.Fatalf("decision=%+v err=%v", decision, err)
	}
	request.Risk = string(domain.RiskR2)
	decision, err = evaluator.Evaluate(context.Background(), request)
	if err != nil || decision.Effect != security.RequireApproval || decision.RequiredApprovals < 1 {
		t.Fatalf("approval floor=%+v err=%v", decision, err)
	}
}

func TestUnifiedEvaluatorMergesConstraints(t *testing.T) {
	zero := 0
	constraints, err := security.CompileConstraints([]security.ConstraintRule{{Name: "rollout", Version: "v1", CanaryPercent: &zero}})
	if err != nil {
		t.Fatal(err)
	}
	evaluator := UnifiedEvaluator{Gate: Engine{Version: "policy-v1"}, Constraints: constraints}
	decision, err := evaluator.Evaluate(context.Background(), security.Request{Operation: security.ToolExecute, TenantID: "t", Risk: "R0", ResourceRef: "*", OccurredAt: time.Now(), Attributes: map[string]string{"tool_name": "metrics"}})
	if err != nil || decision.Effect != security.Deny || decision.PolicyVersion == "policy-v1" {
		t.Fatalf("merged=%+v err=%v", decision, err)
	}
}

func TestUnifiedFrameworkOperationsRespectRulesAndToolFloor(t *testing.T) {
	engine, err := NewRuleEngine(RuleConfig{Rules: []Rule{{Name: "block-egress", Match: Match{Tools: []string{"model.egress"}}, Effect: Deny}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		op   security.Operation
		gate Gate
		want security.Effect
	}{
		{security.ArtifactWrite, Default(), security.Allow},
		{security.MemoryWrite, engine, security.Allow},
		{security.ModelEgress, Default(), security.Allow},
		{security.ModelEgress, engine, security.Deny},
		{security.ToolExecute, Default(), security.RequireApproval},
		{security.MCPInvoke, Default(), security.RequireApproval},
	} {
		req := security.Request{Operation: tc.op, ResourceRef: "service", Risk: "R1", Attributes: map[string]string{"tool_name": "model.egress", "tool_source": "harness"}}
		d, err := (UnifiedEvaluator{Gate: tc.gate}).Evaluate(t.Context(), req)
		if err != nil || d.Effect != tc.want {
			t.Fatalf("%s got %+v %v", tc.op, d, err)
		}
	}
	if _, err := (UnifiedEvaluator{}).Evaluate(t.Context(), security.Request{Operation: security.ArtifactWrite}); err == nil {
		t.Fatal("unconfigured gate accepted")
	}
}
