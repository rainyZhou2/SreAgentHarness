package action_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/work"
)

type compensationWithoutReceipt struct{ *fakeDeploy }

func (f compensationWithoutReceipt) Descriptor() action.Descriptor {
	d := f.fakeDeploy.Descriptor()
	d.SupportsRollback, d.Compensation = true, d.Name
	return d
}

type plannedCompensation struct{ compensationWithoutReceipt }

func (plannedCompensation) PlanCompensation(context.Context, action.Record) (action.CompensationPlan, error) {
	return action.CompensationPlan{Args: json.RawMessage(`{"to_image":"checkout:v2"}`),
		TargetUID: "deployment-uid", TargetVersion: "2"}, nil
}

func TestConcurrentCompensationRequiresOneFreshApproval(t *testing.T) {
	forEachStore(t, func(t *testing.T, e *env) {
		ex := plannedCompensation{compensationWithoutReceipt{e.deploy("deployment.rollback", domain.RiskR1)}}
		ex.noInspect = true
		rt := e.runtime(ex)
		rt.RequireEffectVerification = true
		e.observe("checkout:v2", 1, e.clock.now())
		wid := e.work()
		rec := e.propose(rt, wid, ex.name, "checkout:v1")
		e.clock.add(time.Second)
		if _, err := rt.Execute(e.ctx, e.tn, rec.ID); err != nil {
			t.Fatal(err)
		}
		if r, err := rt.VerifyEffect(e.ctx, e.tn, rec.ID, e.clock.now().Add(-time.Second)); err != nil || r.State != action.StateDegraded {
			t.Fatalf("verify: %s %v", r.State, err)
		}
		blocked := work.StatusBlocked
		if _, err := e.store.ApplyWork(e.ctx, work.Mutation{TenantID: e.tn, WorkID: wid, Status: &blocked, ActorType: "system"}); err != nil {
			t.Fatal(err)
		}
		var comps [2]action.Record
		var errs [2]error
		var group sync.WaitGroup
		for i := range comps {
			replica := e.runtime(ex)
			group.Add(1)
			go func() {
				defer group.Done()
				_, comps[i], errs[i] = replica.ProposeCompensation(e.ctx, e.tn, rec.ID, "operator", "preauthorized")
			}()
		}
		group.Wait()
		c := comps[0]
		var args struct {
			ToImage string `json:"to_image"`
		}
		decodeErr := json.Unmarshal(c.Args, &args)
		if errs[0] != nil || errs[1] != nil || c.ID == "" || c.ID != comps[1].ID ||
			c.State != action.StateWaitingApproval || decodeErr != nil || args.ToImage != "checkout:v2" || c.RestoreEffectKey != rec.EffectKey {
			t.Fatalf("compensations: %+v errors=%v", comps, errs)
		}
		w, err := e.store.GetWork(e.ctx, e.tn, wid)
		if err != nil || w.Status != work.StatusActive {
			t.Fatalf("linked compensation did not wake the blocked Work: %s %v", w.Status, err)
		}
		if _, err := rt.Execute(e.ctx, e.tn, c.ID); !errors.Is(err, action.ErrInvalidState) || ex.callCount() != 1 {
			t.Fatalf("sent without approval: %v calls=%d", err, ex.callCount())
		}
		if _, err := rt.Decide(e.ctx, e.tn, c.ID, "operator", "approve", c.IntentHash, "", "work-owner"); !errors.Is(err, action.ErrApprovalMismatch) {
			t.Fatalf("proposer self-approved: %v", err)
		}
		if _, err := rt.Decide(e.ctx, e.tn, c.ID, "reviewer", "approve", c.IntentHash, "", "work-owner"); err != nil {
			t.Fatal(err)
		}
		if r, err := rt.Execute(e.ctx, e.tn, c.ID); err != nil || r.State != action.StateApplied || ex.callCount() != 2 {
			t.Fatalf("execute compensation: %s calls=%d %v", r.State, ex.callCount(), err)
		}
		cancelled := work.StatusCancelled
		if _, err := e.store.ApplyWork(e.ctx, work.Mutation{TenantID: e.tn, WorkID: wid, Status: &cancelled, ActorType: "system"}); err != nil {
			t.Fatal(err)
		}
		ex.noInspect = false
		if r, err := rt.VerifyEffect(e.ctx, e.tn, c.ID, e.clock.now().Add(time.Minute)); err != nil || r.State != action.StateVerified {
			t.Fatalf("verify orphaned compensation: %s %v", r.State, err)
		}
		original, err := e.store.GetAction(e.ctx, e.tn, rec.ID)
		if err != nil || original.State != action.StateCompensated {
			t.Fatalf("original action was not settled: %s %v", original.State, err)
		}
	})
}

func TestCompensationCannotReuseForwardArguments(t *testing.T) {
	forEachStore(t, func(t *testing.T, e *env) {
		ex := compensationWithoutReceipt{e.deploy("deployment.rollback", domain.RiskR1)}
		ex.noInspect = true
		rt := e.runtime(ex)
		rt.RequireEffectVerification = true
		e.observe("checkout:v2", 1, e.clock.now())
		rec := e.propose(rt, e.work(), ex.name, "checkout:v1")
		if _, err := rt.Execute(e.ctx, e.tn, rec.ID); err != nil {
			t.Fatal(err)
		}
		if r, err := rt.VerifyEffect(e.ctx, e.tn, rec.ID, e.clock.now().Add(-time.Second)); err != nil || r.State != action.StateDegraded {
			t.Fatalf("verify: %s %v", r.State, err)
		}
		if _, _, err := rt.ProposeCompensation(e.ctx, e.tn, rec.ID, "reviewer", "approval_required"); !errors.Is(err, action.ErrUnsupported) {
			t.Fatalf("compensation without a provider planner: %v", err)
		}
		r, err := e.store.GetAction(e.ctx, e.tn, rec.ID)
		if err != nil || r.State != action.StateDegraded || r.CompensationID != "" {
			t.Fatalf("original action was changed: %+v %v", r, err)
		}
	})
}
