package action_test

import (
	"context"
	"errors"
	"testing"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
)

type historyDeploy struct {
	*fakeDeploy
	previous string
}

func (d *historyDeploy) Preflight(context.Context, action.Plan) (action.PreflightResult, error) {
	return action.PreflightResult{Allowed: true, ResolvedEffectHash: cpkit.MustHash(d.previous)}, nil
}

func TestApprovalBindsResolvedEffect(t *testing.T) {
	forEachStore(t, func(t *testing.T, e *env) {
		ex := &historyDeploy{e.deploy("deployment.rollback", domain.RiskR2), "v1"}
		rt := e.runtime(ex)
		w := e.work()
		e.observe("checkout:v3", 1, e.clock.now())
		first := e.propose(rt, w, ex.name, "")
		if first.State != action.StateWaitingApproval || first.ResolvedEffectHash != cpkit.MustHash(ex.previous) {
			t.Fatalf("first proposal: %+v", first)
		}
		if same := e.propose(rt, w, ex.name, ""); same.ID != first.ID {
			t.Fatal("identical effect not deduplicated")
		}
		ex.previous = "v2"
		second := e.propose(rt, w, ex.name, "")
		if second.IntentHash == first.IntentHash || second.EffectKey == first.EffectKey {
			t.Fatal("approval did not bind the resolved effect")
		}
		if _, err := rt.Decide(e.ctx, e.tn, second.ID, "reviewer", "approve", first.IntentHash, "", "work-owner"); !errors.Is(err, action.ErrApprovalMismatch) {
			t.Fatalf("accepted stale approval: %v", err)
		}
	})
}
