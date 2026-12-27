package workengine

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/localstore"
	"go-sre-harness/internal/obs"
	"go-sre-harness/internal/policy"
	"go-sre-harness/internal/security"
	securitywire "go-sre-harness/internal/security/wire"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/tools"
)

func TestReviewReadsHaveIndependentSecurityDecisions(t *testing.T) {
	ctx := t.Context()
	kernel, err := localstore.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer kernel.Close()
	control, err := cpsql.OpenSharedSQLite(ctx, kernel.SQLite())
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	rt, err := securitywire.New(control, cpsql.NewSecurityRecorder(control), kernel, securitywire.Config{}, security.ModeEnforce, obs.NewMetrics().Reg)
	if err != nil {
		t.Fatal(err)
	}
	if err = rt.SetPolicyGate(policy.Default()); err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	tool := &tools.Func{Desc: tools.Descriptor{Name: "metrics.samples", Source: "native", Risk: domain.RiskR0}, Fn: func(ctx context.Context, _ string, _ json.RawMessage) (json.RawMessage, error) {
		info, _ := tools.CallInfoFrom(ctx)
		binding, ok := security.DecisionFrom(ctx)
		if !ok || binding.DecisionID == "" || seen[binding.DecisionID] || info.Subject != "reviewer" || info.WorkID != "work1" || info.AttemptID == "" {
			t.Fatal("missing, reused or misattributed decision")
		}
		seen[binding.DecisionID] = true
		return json.RawMessage(`{}`), nil
	}}
	guarded := tools.WithSecurity(tool, rt.Service, "local")
	args := json.RawMessage(`{}`)
	if _, err := ReadReviewTool(ctx, guarded, args); !errors.Is(err, ErrReviewScope) {
		t.Fatal("read without reviewer scope")
	}
	ctx = tools.WithCallInfo(ctx, tools.CallInfo{TenantID: "tenant", Subject: "reviewer", WorkID: "work1", RunID: "action1", StepID: "review"})
	for range 2 {
		if _, err := ReadReviewTool(ctx, guarded, args); err != nil {
			t.Fatal(err)
		}
	}
	tool.Desc.Risk = domain.RiskR2
	if _, err := ReadReviewTool(ctx, guarded, args); !errors.Is(err, ErrReviewScope) || tool.Calls() != 2 {
		t.Fatalf("unsafe review: %v, %d", err, tool.Calls())
	}
}
