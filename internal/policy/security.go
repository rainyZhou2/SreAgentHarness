package policy

import (
	"context"
	"strings"

	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/security"
	"go-sre-harness/internal/tools"
)

type UnifiedEvaluator struct {
	Gate        Gate
	Constraints *security.CompiledConstraints
}

func (e UnifiedEvaluator) Evaluate(ctx context.Context, request security.Request) (security.PolicyDecision, error) {
	if e.Gate == nil {
		return security.PolicyDecision{}, &security.Error{Code: security.PolicyUnavailable, Message: "policy gate is not configured"}
	}
	descriptor := tools.Descriptor{
		Name: request.Attributes["tool_name"], Version: request.Attributes["tool_version"],
		Risk: domain.RiskClass(request.Risk), TargetArg: request.Attributes["tool_target_arg"], Source: request.Attributes["tool_source"],
		Labels: map[string]string{},
	}
	for key, value := range request.Attributes {
		if name, ok := strings.CutPrefix(key, "tool_label_"); ok {
			descriptor.Labels[name] = value
		}
	}
	switch request.Operation {
	case security.ToolExecute, security.MCPInvoke:
		if descriptor.Name == "" {
			return security.PolicyDecision{}, &security.Error{Code: security.InvalidRequest, Message: "tool name is required"}
		}
	default:
		descriptor = tools.Descriptor{Name: string(request.Operation), Source: "harness", Risk: domain.RiskClass(request.Risk)}
	}
	verdict := EvaluateRequest(ctx, Guarded(e.Gate), Request{operation: request.Operation, TenantID: request.TenantID, RunID: request.RunID, ActionID: request.ActionID, Tool: &descriptor,
		Target: request.ResourceRef, Args: request.Input, Now: request.OccurredAt})
	decision := securityDecision(verdict)
	if e.Constraints == nil {
		return decision, nil
	}
	constraint, err := e.Constraints.Evaluate(request, request.OccurredAt)
	if err != nil {
		return security.PolicyDecision{}, err
	}
	return security.Merge([]security.PolicyDecision{decision, constraint}, request.OccurredAt)
}

func securityDecision(decision Decision) security.PolicyDecision {
	effect := security.Deny
	switch decision.Verdict {
	case Allow:
		effect = security.Allow
	case RequireApproval:
		effect = security.RequireApproval
	}
	return security.PolicyDecision{Effect: effect, RequiredApprovals: decision.RequiredApprovals, PolicyVersion: decision.PolicyVersion,
		Reasons: []security.Reason{{Code: "policy_" + string(decision.Verdict), Message: decision.Reason}}}
}

// Internal writes have no tool intent to approve. Only these operations use
// this default. Explicit rules, constraints and revocations still apply.
func (e Engine) EvaluateRequest(_ context.Context, r Request) Decision {
	if r.Tool != nil && r.Tool.Risk == domain.RiskR1 && r.Target != "" {
		switch r.operation {
		case security.ArtifactWrite, security.MemoryWrite, security.ModelEgress:
			return Decision{Verdict: Allow, Reason: "harness operation", Risk: r.Tool.Risk, PolicyVersion: e.Version}
		}
	}
	return e.Evaluate(r.Tool, r.Target)
}
