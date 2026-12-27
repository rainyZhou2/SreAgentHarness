// Package wire connects the shared policy and audit path in both runtimes.
package wire

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"go-sre-harness/internal/auth"
	"go-sre-harness/internal/obs"
	"go-sre-harness/internal/policy"
	"go-sre-harness/internal/security"
	"go-sre-harness/internal/security/revocation"
)

type Config struct {
	Constraints []security.ConstraintRule `json:"constraints,omitempty"`
}

type Runtime struct {
	Service     *security.Service
	Revocations *revocation.Service
	Cache       *revocation.Cache
	constraints *security.CompiledConstraints
}

func New(store revocation.Store, recorder security.DecisionRecorder, approvals security.ApprovalVerifier, cfg Config, mode security.Mode, metrics *obs.Registry) (*Runtime, error) {
	if store == nil || recorder == nil || approvals == nil || !mode.Valid() || metrics == nil {
		return nil, errors.New("security requires a control store, decision recorder, approval verifier, valid mode and metrics")
	}
	constraints, err := security.CompileConstraints(cfg.Constraints)
	if err != nil {
		return nil, fmt.Errorf("security constraints: %w", err)
	}
	cache := revocation.NewCache(store, time.Now)
	observer := newSecurityObserver(metrics)
	service := &security.Service{
		Mode:             mode,
		Revocations:      revocation.RequestReader{Reader: cache},
		FreshRevocations: revocation.RequestReader{Reader: store},
		Recorder:         recorder,
		Approvals:        workflowApprovals{approvals},
		Observer:         observer,
	}
	revocations := &revocation.Service{Store: store, Cache: cache, Observer: observer}
	return &Runtime{Service: service, Revocations: revocations, Cache: cache, constraints: constraints}, nil
}

func (r *Runtime) SetPolicyGate(gate policy.Gate) error {
	if gate == nil {
		return errors.New("security policy gate is required")
	}
	r.Service.Evaluator = policy.UnifiedEvaluator{Constraints: r.constraints, Gate: gate}
	return nil
}

type securityObserver struct {
	decisions     obs.Counter
	latency       obs.Histogram
	notifications obs.Counter
}

func newSecurityObserver(registry *obs.Registry) *securityObserver {
	return &securityObserver{
		decisions:     registry.Counter("harness_security_decisions_total", "Unified security decisions.", "operation", "effect", "mode"),
		latency:       registry.Histogram("harness_security_decision_seconds", "Unified security decision latency.", nil, "operation", "mode"),
		notifications: registry.Counter("harness_security_notification_failures_total", "Security notification failures.", "scope"),
	}
}

func (o *securityObserver) Decision(observation security.Observation) {
	o.decisions.Inc(string(observation.Operation), string(observation.Effect), string(observation.Mode))
	o.latency.Observe(observation.Duration.Seconds(), string(observation.Operation), string(observation.Mode))
}

func (o *securityObserver) NotificationFailed(scope string) {
	o.notifications.Inc(scope)
}

type workflowApprovals struct{ tools security.ApprovalVerifier }

func (a workflowApprovals) VerifyApproval(ctx context.Context, req security.Request, required int) error {
	if req.Operation != security.MemoryPublish {
		return a.tools.VerifyApproval(ctx, req, required)
	}
	// Only the dedicated version-bound verification and approval commands
	// carry a principal. Direct publication and multi-approver rules fail closed.
	p, ok := auth.FromContext(ctx)
	if ok && required == 1 && p.Tenant == req.TenantID && p.Subject == req.Subject && req.Attributes["memory_actor"] == req.Subject {
		switch req.Attributes["memory_workflow"] {
		case "verify":
			if slices.Contains(p.Roles, auth.Service) {
				return nil
			}
		case "approve":
			if p.Has(auth.Approver) {
				return nil
			}
		}
	}
	return &security.Error{Code: security.ApprovalRequired, Message: "memory publication requires an authenticated verifier or approver"}
}
