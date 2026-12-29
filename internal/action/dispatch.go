package action

import (
	"context"
	"fmt"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/governance"
	"go-sre-harness/internal/policy"
	"go-sre-harness/internal/quota"
	"go-sre-harness/internal/security"
)

type WorkAuthority struct {
	WorkID          string
	ExpectedVersion int64
	LeaseOwner      string
	LeaseEpoch      int64
}

type DispatchClaim struct {
	Authority         *WorkAuthority
	Resources         []quota.Quote
	TargetRefs        []string
	KernelTargets     []string
	LockUntil         time.Time
	DecisionID        string
	RequiredApprovals int
	Preauthorized     bool
	DistinctApprover  bool
}

type DispatchStore interface {
	ClaimDispatch(context.Context, Record, int64, DispatchClaim) (Record, error)
}

type ClaimedDispatchStore interface {
	DispatchStore
	RejectDispatch(context.Context, Record, int64, WorkAuthority) (Record, error)
}

func (rt *Runtime) evaluatePolicy(ctx context.Context, desc Descriptor, plan Plan, now time.Time) policy.Decision {
	gate := rt.Policy
	if gate == nil {
		gate = policy.Default()
	}
	td := toolDescriptor(desc)
	return policy.EvaluateRequest(ctx, policy.Guarded(gate), policy.Request{
		TenantID: plan.TenantID, RunID: plan.RunID, ActionID: plan.ID, Tool: &td, Target: plan.TargetRef,
		Args: plan.Args, Now: now,
	})
}

func (rt *Runtime) allowsTarget(target string) bool {
	if len(rt.Scope) == 0 {
		return true
	}
	for _, scope := range rt.Scope {
		if cpkit.RefMatches(scope, target) {
			return true
		}
	}
	return false
}

func (rt *Runtime) productionSecurity() bool {
	return rt.SecurityTier != governance.TierLocal && rt.SecurityTier != governance.TierStaging
}

func (rt *Runtime) securityRequest(plan Plan, target string, now time.Time) security.Request {
	tier := rt.SecurityTier
	if rt.productionSecurity() {
		tier = governance.TierProduction
	}
	subject := plan.ProposedBy
	if subject == "" {
		subject = plan.ActorScope
	}
	return security.Request{
		RequestID: plan.ID, Operation: security.ToolExecute, TenantID: plan.TenantID, Subject: subject,
		ResourceRef: target, Environment: string(tier), Risk: string(plan.Risk),
		InputHash: cpkit.MustHash(plan.Args), Input: plan.Args, WorkID: plan.WorkID,
		RunID: plan.RunID, ActionID: plan.ID, OccurredAt: now,
		Attributes: map[string]string{
			"tool_name": "action:" + plan.ActionName, "tool_version": plan.ActionVersion,
			"tool_source": "action", "tool_target_arg": "target",
			"action_intent_hash": plan.IntentHash,
		},
	}
}

func (rt *Runtime) authorize(ctx context.Context, plan Plan, target string, now time.Time) (security.PolicyDecision, error) {
	decision, err := rt.Security.Authorize(ctx, rt.securityRequest(plan, target, now))
	if err != nil {
		return decision, err
	}
	if !security.Mode(decision.Mode).Valid() || (rt.productionSecurity() && decision.Mode != string(security.ModeEnforce)) {
		return decision, fmt.Errorf("%w: production actions require enforced authorization", ErrPrecondition)
	}
	return decision, nil
}

func (r Record) ApprovalsSatisfied(required int, preauthorized, distinct bool, revoked map[string]bool, now time.Time) bool {
	if !now.Before(r.ExpiresAt) {
		return false
	}
	if required == 0 {
		return true
	}
	if g := r.BreakGlass; required == 1 && g != nil && g.IntentHash == r.IntentHash &&
		now.Before(g.ExpiresAt) && !revoked[g.Actor] {
		return true
	}
	seen := make(map[string]struct{})
	for _, a := range r.ApprovalLog {
		if a.IntentHash != r.IntentHash || a.ApproverID == "" || a.At.After(now) || revoked[a.ApproverID] {
			continue
		}
		if a.Decision == "preauthorized" && required == 1 && preauthorized {
			return true
		}
		if a.Decision == "approve" && (!distinct || a.ApproverID != r.ProposedBy) {
			seen[a.ApproverID] = struct{}{}
		}
	}
	return len(seen) >= required
}
