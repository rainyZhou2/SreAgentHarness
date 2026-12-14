package policy

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/tools"
)

func TestShadowExprGateComparisonAndRequiredCompileFailClosed(t *testing.T) {
	base, err := NewRuleEngine(RuleConfig{
		Version:                "v1",
		DefaultEnvironment:     "staging",
		AllowR1WithoutApproval: true,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	// Shadow expression rule expresses a cross-argument constraint that static
	// glob rules cannot express: args.replicas > args.max_safe_replicas -> deny.
	var observed []ShadowPolicyComparison
	gate, err := NewShadowExprGate(base, []ExprRule{
		{
			Name:   "step-bound",
			Expr:   `tool == "deployment.scale" && args.replicas > 10`,
			Effect: Deny,
			Reason: "replicas above 10 forbidden by expression guard",
		},
	}, false)
	if err != nil {
		t.Fatal(err)
	}
	gate.Observer = func(_ Request, cmp ShadowPolicyComparison) {
		observed = append(observed, cmp)
	}

	scaleDesc := &tools.Descriptor{Name: "deployment.scale", Risk: domain.RiskR1, TargetArg: "target"}
	req := Request{
		TenantID: "tenant-a",
		Tool:     scaleDesc,
		Target:   "deployment://staging/search",
		Args:     json.RawMessage(`{"replicas":16}`),
	}

	// 1. Shadow mode: Primary allows (R1 in staging), Shadow denies -> Diverged=true, Primary preserved.
	dec := EvaluateRequest(context.Background(), gate, req)
	if dec.Verdict != Allow || dec.Shadow == nil || !dec.Shadow.Diverged || dec.Shadow.ShadowVerdict != Deny {
		t.Fatalf("expected shadow divergence without altering primary verdict: %+v (shadow=%+v)", dec, dec.Shadow)
	}
	if len(observed) != 1 || !observed[0].Diverged {
		t.Fatalf("expected observer notification, got %+v", observed)
	}

	// 2. Enforce mode: out-of-bounds parameter is refused (Deny wins over Allow).
	gate.Enforce = true
	decEnf := EvaluateRequest(context.Background(), gate, req)
	if decEnf.Verdict != Deny || !strings.Contains(decEnf.Reason, "step-bound") {
		t.Fatalf("enforce mode must deny out-of-bounds parameter: %+v", decEnf)
	}

	// 3. Required expression policy compile failure MUST fail closed on writes even in shadow mode,
	// while still permitting read-only R0 tools so operators can diagnose.
	brokenGate, err := NewShadowExprGate(base, []ExprRule{
		{
			Name:     "mandatory-guard",
			Expr:     `args.replicas > (`, // syntax error
			Effect:   Deny,
			Required: true,
		},
	}, false)
	if err != nil || !brokenGate.HasCompileErrors() {
		t.Fatalf("expected broken required gate with recorded compile error: err=%v", err)
	}
	writeDec := EvaluateRequest(context.Background(), brokenGate, req)
	if writeDec.Verdict != Deny || !strings.Contains(writeDec.Reason, "failed to compile") {
		t.Fatalf("broken required policy must refuse writes fail-closed: %+v", writeDec)
	}
	readDesc := &tools.Descriptor{Name: "k8s.describe", Risk: domain.RiskR0}
	readDec := EvaluateRequest(context.Background(), brokenGate, Request{TenantID: "tenant-a", Tool: readDesc})
	if readDec.Verdict != Allow {
		t.Fatalf("read-only diagnostic tool should remain allowed: %+v", readDec)
	}
}
