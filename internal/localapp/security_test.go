package localapp

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/api"
	"go-sre-harness/internal/artifact"
	"go-sre-harness/internal/auth"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/localstore"
	"go-sre-harness/internal/memory"
	"go-sre-harness/internal/obs"
	"go-sre-harness/internal/policy"
	"go-sre-harness/internal/security"
	"go-sre-harness/internal/security/revocation"
	contracts "go-sre-harness/internal/store"
	"go-sre-harness/internal/tools"
)

func TestLocalRejectsSeparateControlWithoutWriting(t *testing.T) {
	for _, custom := range []bool{true, false} {
		dir := t.TempDir()
		path := filepath.Join(dir, "controlplane.db")
		t.Setenv("HARNESS_CONTROLPLANE_DB", "")
		if custom {
			path = filepath.Join(dir, "custom.db")
			t.Setenv("HARNESS_CONTROLPLANE_DB", path)
		}
		if err := os.WriteFile(path, []byte("untouched"), 0600); err != nil {
			t.Fatal(err)
		}
		err := Run(t.Context(), Config{DataDir: dir})
		if err == nil || !strings.Contains(err.Error(), "harness local merge") {
			t.Fatalf("split store accepted: %v", err)
		}
		if data, err := os.ReadFile(path); err != nil || string(data) != "untouched" {
			t.Fatal("source changed", err)
		}
		if _, err := os.Stat(filepath.Join(dir, "harness.db")); !os.IsNotExist(err) {
			t.Fatal("unexpected kernel mutation", err)
		}
	}
}

func TestLocalSecurityCommit(t *testing.T) {
	for _, mode := range []security.Mode{security.ModeEnforce, security.ModeShadow} {
		for _, scenario := range []string{"valid", "revoked", "missing", "tampered"} {
			t.Run(string(mode)+"/"+scenario, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				kernel, err := localstore.Open(filepath.Join(t.TempDir(), "harness.db"))
				if err != nil {
					t.Fatal(err)
				}
				defer kernel.Close()
				control, err := openLocalControl(ctx, kernel, LocalFile{}, mode, policy.Default(), obs.NewMetrics())
				if err != nil {
					t.Fatal(err)
				}
				intent := &domain.ActionIntent{ToolName: "deploy.restart", ToolVersion: "1", Target: "api", RiskClass: domain.RiskR1, Environment: "local",
					InputHash: artifact.Hash([]byte("input")), ActionHash: artifact.Hash([]byte("action"))}
				run, _, err := kernel.CreateRun(ctx, domain.CreateRunRequest{TenantID: tenant, GoalRef: "g", GoalHash: "goal", InitialSteps: []domain.PlannedStep{{Kind: domain.StepTool, Intent: intent, InputHash: intent.InputHash, Status: domain.StepWaitingApproval, RequiredApprovals: 1}}})
				if err != nil {
					t.Fatal(err)
				}
				pending, err := kernel.ListApprovals(ctx, tenant, run.ID)
				if err != nil || len(pending) != 1 {
					t.Fatal("approvals", pending, err)
				}
				body, err := json.Marshal(map[string]string{"approval_request_id": pending[0].ID, "action_hash": intent.ActionHash})
				if err != nil {
					t.Fatal(err)
				}
				if _, err = kernel.ApplyCommand(ctx, tenant, run.ID, domain.CommandRequest{ExpectedVersion: &run.Version, ActorID: "operator", Type: domain.CmdApproveTool, IdempotencyKey: "approve", Payload: body}); err != nil {
					t.Fatal(err)
				}
				lease, err := kernel.ClaimStep(ctx, run.ID, "worker", time.Minute)
				if err != nil {
					t.Fatal(err)
				}
				if _, _, err := kernel.PrepareEffect(ctx, lease, intent.Target); err != nil {
					t.Fatal(err)
				}
				calls := 0
				tool := tools.WithSecurity(&tools.Func{Desc: tools.Descriptor{Name: intent.ToolName, Version: intent.ToolVersion, TargetArg: "service", Risk: intent.RiskClass},
					Fn: func(context.Context, string, json.RawMessage) (json.RawMessage, error) {
						calls++
						return json.RawMessage(`{}`), nil
					}}, control.security.Service, "local")
				callCtx := security.WithDecisionSlot(tools.WithCallInfo(ctx, tools.CallInfo{TenantID: tenant, RunID: run.ID, Subject: lease.Subject, ActionID: lease.Intent.ID, ActionInputHash: intent.InputHash, AttemptID: lease.AttemptID}))
				if _, err := tool.Invoke(callCtx, lease.IdempotencyKey, json.RawMessage(`{"service":"api"}`)); err != nil || calls != 1 {
					t.Fatal("invoke", calls, err)
				}
				binding, ok := security.DecisionFrom(callCtx)
				if !ok || binding.Mode != mode || binding.DecisionID == "" {
					t.Fatal("binding", binding)
				}
				res := domain.StepSuccess{Complete: true, SideEffect: true, OutputRef: "result", SecurityDecisionID: binding.DecisionID}
				want := security.InvalidRequest
				switch scenario {
				case "revoked":
					_, err = control.security.Revocations.Revoke(ctx, revocation.Event{TenantID: tenant, Scope: "run", ScopeID: run.ID, IdempotencyKey: "stop", ActorID: "admin", Reason: "stop"})
					if err != nil {
						t.Fatal(err)
					}
					want = security.Revoked
				case "missing":
					res.SecurityDecisionID = ""
				case "tampered":
					if _, err := kernel.SQLite().ExecContext(ctx, `UPDATE security_decision_audit SET request_json=json_set(request_json,'$.action_id','foreign') WHERE decision_id=?`, binding.DecisionID); err != nil {
						t.Fatal(err)
					}
				}
				err = kernel.CommitSuccess(ctx, lease, res)
				if scenario == "valid" {
					if err != nil {
						t.Fatal(err)
					}
					return
				}
				var sec *security.Error
				if !errors.As(err, &sec) || sec.Code != want {
					t.Fatalf("expected %s, got %v", want, err)
				}
				if status, err := kernel.AttemptStatus(ctx, lease); err != nil || status != "RUNNING" {
					t.Fatal("attempt changed", status, err)
				}
				if current, err := kernel.GetRun(ctx, tenant, run.ID); err != nil || current.Status != domain.RunRunning {
					t.Fatal("run changed", current.Status, err)
				}
			})
		}
	}
}

func TestLocalSecurityConstraintsAndRevocationSurviveRestart(t *testing.T) {
	cfg := LocalFile{}
	zero := 0
	cfg.Security.Constraints = []security.ConstraintRule{{Name: "freeze", Version: "v1", Operations: []security.Operation{security.ModelEgress}, CanaryPercent: &zero}}
	path := filepath.Join(t.TempDir(), "harness.db")
	ctx := t.Context()
	for _, first := range []bool{true, false} {
		kernel, err := localstore.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		control, err := openLocalControl(ctx, kernel, cfg, security.ModeShadow, policy.Default(), obs.NewMetrics())
		if err != nil {
			t.Fatal(err)
		}
		req := security.Request{TenantID: tenant, Subject: "operator", Operation: security.ModelEgress, ResourceRef: "model://reasoner", Risk: "R1", InputHash: artifact.Hash(nil)}
		decision, err := control.security.Service.Authorize(ctx, req)
		if err != nil || decision.Effect != security.Deny {
			t.Fatal("egress did not close", err)
		}
		if first {
			if _, err := control.security.Revocations.Revoke(ctx, revocation.Event{TenantID: tenant, Scope: "subject", ScopeID: "operator", IdempotencyKey: "stop", ActorID: "admin", Reason: "stop"}); err != nil {
				t.Fatal(err)
			}
		}
		req.Operation = security.ArtifactRead
		req.Risk = "R0"
		decision, err = control.security.Service.Authorize(ctx, req)
		if err != nil || decision.Effect != security.Deny || decision.PolicyVersion != "revocation" {
			t.Fatal("revocation lost", decision, err)
		}
		if err := kernel.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestLocalSecurityMemoryWorkflow(t *testing.T) {
	ctx := t.Context()
	kernel, err := localstore.Open(filepath.Join(t.TempDir(), "harness.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer kernel.Close()
	c, err := openLocalControl(ctx, kernel, LocalFile{}, security.ModeEnforce, policy.Default(), obs.NewMetrics())
	if err != nil {
		t.Fatal(err)
	}
	store := api.WithMemorySecurity(kernel, c.security.Service)
	as := func(subject string, role auth.Role) context.Context {
		return auth.WithPrincipal(security.WithCaller(ctx, security.Caller{TenantID: tenant, Subject: subject}), auth.Principal{Tenant: tenant, Subject: subject, Roles: []auth.Role{role}})
	}
	alice := memory.WithAccessContext(as("alice", auth.Operator), memory.AccessContext{TenantID: tenant, Subjects: []string{"user:alice", "role:operator", "role:viewer"}})
	m, _, err := store.CreateMemory(alice, memory.NewMemory{TenantID: tenant, Scope: "service", ScopeID: "api", Type: "procedural", Status: memory.StatusCandidate, Subject: "api:runbook", Title: "Runbook", Content: "verify", ContentHash: "content", EvidenceRefs: []string{"evidence:1"}, Trust: "T2", Sensitivity: "internal", CreatedBy: "alice"})
	if err != nil {
		t.Fatal(err)
	}
	input := memory.VerificationInputFor(m, "decision:1", "outcome:1")
	if _, _, err := store.VerifyMemory(alice, input, "alice", "request-1"); err == nil {
		t.Fatal("unprivileged verifier accepted")
	}
	if _, _, err := store.VerifyMemory(as("machine", auth.Service), input, "machine", "request-1"); err != nil {
		t.Fatal(err)
	}
	reviewer := as("reviewer", auth.Approver)
	if _, err := store.ApproveMemory(reviewer, tenant, m.ID, m.Version, "another"); err == nil {
		t.Fatal("unbound reviewer accepted")
	}
	if approved, err := store.ApproveMemory(reviewer, tenant, m.ID, m.Version, "reviewer"); err != nil || approved.Status != memory.Approved {
		t.Fatal("approval", err)
	}
	if _, _, err := store.CreateMemory(alice, memory.NewMemory{TenantID: tenant, Scope: "user", ScopeID: "alice", Type: "semantic", Status: memory.Approved, Subject: "preference", Title: "key", Content: "private", ContentHash: "private", Sensitivity: "restricted", Trust: "T2", CreatedBy: "alice"}); err != nil {
		t.Fatal(err)
	}
	pager := store.(interface {
		ListMemoriesPage(context.Context, string, contracts.MemoryFilter, string) ([]memory.Memory, string, error)
	})
	if page, next, err := pager.ListMemoriesPage(alice, tenant, contracts.MemoryFilter{Limit: 1}, ""); err != nil || len(page) != 1 || next == "" {
		t.Fatal("paging", len(page), next, err)
	}
	if _, err := c.security.Revocations.Revoke(ctx, revocation.Event{TenantID: tenant, Scope: "subject", ScopeID: "alice", IdempotencyKey: "stop", ActorID: "admin", Reason: "stop"}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.GetMemory(alice, tenant, m.ID); err == nil {
		t.Fatal("revoked memory access")
	}
	if _, err := store.UpdateMemory(alice, memory.Revision{ID: m.ID, TenantID: tenant, Actor: "alice"}); err == nil {
		t.Fatal("revoked memory update")
	}
}
