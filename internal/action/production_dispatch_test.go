package action_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/policy"
	"go-sre-harness/internal/security"
	"go-sre-harness/internal/security/revocation"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/world"
)

type approvalPolicy struct {
	policy.Engine
	required int
}

type dispatchRevoker struct {
	security.Authorizer
	store   *cpsql.Store
	subject string
}

func (r dispatchRevoker) Authorize(ctx context.Context, req security.Request) (security.PolicyDecision, error) {
	decision, err := r.Authorizer.Authorize(ctx, req)
	if err == nil && req.Attributes["action_intent_hash"] != "" {
		_, err = r.store.RevokeSecurity(ctx, revocation.Event{TenantID: req.TenantID, Scope: "subject", ScopeID: r.subject,
			ActorID: "security-operator", IdempotencyKey: "revoke-approver", Reason: "production access revoked"})
	}
	return decision, err
}

func TestProductionDispatchChecksRevocationAtCommit(t *testing.T) {
	forEachStore(t, func(t *testing.T, e *env) {
		for _, revoke := range []bool{false, true} {
			name := "allowed"
			if revoke {
				name = "revoked"
			}
			t.Run(name, func(t *testing.T) {
				e.alias("uid-" + name)
				e.observe("checkout:v2", 1, e.clock.now())
				executor := e.deploy("deployment.rollback", domain.RiskR2)
				runtime := e.runtime(executor)
				runtime.Identity = action.WorldIdentity{World: e.world}
				reader := revocation.RequestReader{Reader: e.store}
				service := &security.Service{Mode: security.ModeEnforce, Now: e.clock.now,
					Evaluator: policy.UnifiedEvaluator{Gate: runtime.Policy}, Revocations: reader,
					FreshRevocations: reader, Recorder: cpsql.NewSecurityRecorder(e.store)}
				runtime.Security = service
				e.store.RequireActionAuthorization = true
				if revoke {
					runtime.Security = dispatchRevoker{service, e.store, "operator"}
				}
				record := e.propose(runtime, e.work(), executor.name, "checkout:v1")
				approved, err := runtime.Decide(e.ctx, e.tn, record.ID, "operator", "approve", record.IntentHash, "", "work-owner")
				if err != nil || approved.State != action.StateReady {
					t.Fatalf("approval: state=%s err=%v", approved.State, err)
				}
				result, err := runtime.Execute(e.ctx, e.tn, record.ID)
				if revoke {
					if !errors.Is(err, action.ErrPrecondition) || result.State != action.StateRejected || executor.callCount() != 0 {
						t.Fatalf("revoked dispatch: state=%s calls=%d err=%v", result.State, executor.callCount(), err)
					}
				} else if err != nil || result.State != action.StateApplied || executor.callCount() != 1 || result.SecurityDecisionID == "" {
					t.Fatalf("allowed dispatch: state=%s calls=%d decision=%q err=%v", result.State, executor.callCount(), result.SecurityDecisionID, err)
				} else if settled, err := runtime.VerifyEffect(e.ctx, e.tn, result.ID, e.clock.now()); err != nil || settled.State != action.StateVerified {
					t.Fatalf("settle dispatch: state=%s err=%v", settled.State, err)
				}
				e.clock.add(time.Minute)
			})
		}
	})
}

func TestUnknownEffectSurvivesCanonicalRename(t *testing.T) {
	forEachStore(t, func(t *testing.T, e *env) {
		const renamed = "deployment://prod/checkout-renamed"
		e.alias("same-provider-uid")
		executor := &plainExec{name: "deployment.restart", kinds: []string{"deployment"},
			risk: domain.RiskR1, fail: errors.New("result unavailable")}
		runtime := e.runtime(executor)
		runtime.Identity = action.WorldIdentity{World: e.world}
		runtime.LockTTL = time.Second
		firstWork := e.work()
		first := e.plain(runtime, firstWork, executor.name, target)
		if result, err := runtime.Execute(e.ctx, e.tn, first.ID); err != nil || result.State != action.StateEffectUnknown {
			t.Fatalf("dispatch: state=%s err=%v", result.State, err)
		}
		e.clock.add(time.Minute)
		_, err := e.store.UpsertEntity(e.ctx, world.Entity{TenantID: e.tn, Ref: renamed, Kind: "deployment", Source: "k8s",
			Attributes: map[string]string{action.AttrUID: "same-provider-uid"}}, e.clock.now())
		if err != nil {
			t.Fatal(err)
		}
		second := e.plain(runtime, e.work(renamed), executor.name, renamed)
		if _, err := runtime.Execute(e.ctx, e.tn, second.ID); !errors.Is(err, action.ErrTargetBusy) || executor.count() != 1 {
			t.Fatalf("renamed target: calls=%d err=%v", executor.count(), err)
		}
	})
}

func (p *approvalPolicy) EvaluateRequest(_ context.Context, req policy.Request) policy.Decision {
	decision := p.Engine.Evaluate(req.Tool, req.Target)
	if len(req.Args) != 0 {
		decision.Verdict = policy.RequireApproval
		decision.RequiredApprovals = p.required
	}
	return decision
}

func TestDispatchUsesCurrentApprovalQuorum(t *testing.T) {
	forEachStore(t, func(t *testing.T, e *env) {
		executor := e.deploy("deployment.rollback", domain.RiskR2)
		runtime := e.runtime(executor)
		gate := &approvalPolicy{Engine: policy.Default(), required: 1}
		runtime.Policy = gate
		e.observe("checkout:v2", 1, e.clock.now())
		record := e.propose(runtime, e.work(), executor.name, "checkout:v1")
		approved, err := runtime.Decide(e.ctx, e.tn, record.ID, "operator", "approve", record.IntentHash, "", "work-owner")
		if err != nil || approved.State != action.StateReady {
			t.Fatalf("approval: state=%s err=%v", approved.State, err)
		}

		gate.required = 2
		result, err := runtime.Execute(e.ctx, e.tn, record.ID)
		if !errors.Is(err, action.ErrPrecondition) || result.State != action.StateRejected || executor.callCount() != 0 {
			t.Fatalf("dispatch: state=%s calls=%d err=%v", result.State, executor.callCount(), err)
		}
	})
}

func TestLocalDispatchUsesAuditedAuthorization(t *testing.T) {
	forEachStore(t, func(t *testing.T, e *env) {
		for _, mode := range []security.Mode{security.ModeEnforce, security.ModeShadow} {
			for _, revoke := range []bool{false, true} {
				executor := &plainExec{name: "deployment.restart", kinds: []string{"deployment"}, risk: domain.RiskR1}
				rt := e.runtime(executor)
				rt.SecurityTier = "local"
				rt.Identity = action.WorldIdentity{World: e.world}
				reader := revocation.RequestReader{Reader: e.store}
				rt.Security = &security.Service{Mode: mode, Now: e.clock.now, Evaluator: policy.UnifiedEvaluator{Gate: rt.Policy},
					Revocations: reader, FreshRevocations: reader, Recorder: cpsql.NewSecurityRecorder(e.store)}
				e.store.RequireActionAuthorization = true
				e.store.ActionSecurityTier = rt.SecurityTier
				ref := target + "-" + string(mode)
				id := e.work(ref)
				record := e.plain(rt, id, executor.name, ref)
				if revoke {
					_, err := e.store.RevokeSecurity(e.ctx, revocation.Event{TenantID: e.tn, Scope: "work", ScopeID: id, ActorID: "admin", Reason: "revoked", IdempotencyKey: id})
					if err != nil {
						t.Fatal(err)
					}
				}
				result, err := rt.Execute(e.ctx, e.tn, record.ID)
				if revoke {
					if !errors.Is(err, action.ErrPrecondition) || executor.count() != 0 || result.State != action.StateRejected {
						t.Fatalf("%s revoked: state=%s calls=%d err=%v", mode, result.State, executor.count(), err)
					}
				} else if err != nil || executor.count() != 1 || result.SecurityDecisionID == "" {
					t.Fatalf("%s approved: state=%s calls=%d err=%v", mode, result.State, executor.count(), err)
				}
				e.clock.add(time.Minute)
			}
		}
	})
}
