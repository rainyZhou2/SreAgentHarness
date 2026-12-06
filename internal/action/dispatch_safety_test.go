package action_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/work"
)

type timedDispatch struct {
	*fakeDeploy
	started chan struct{}
	release chan struct{}
}

type simulatedDispatch struct{ *fakeDeploy }

type providerVersionDispatch struct{ *fakeDeploy }

func (f providerVersionDispatch) Descriptor() action.Descriptor {
	d := f.fakeDeploy.Descriptor()
	d.VersionFact = ""
	return d
}

func (providerVersionDispatch) Preflight(context.Context, action.Plan) (action.PreflightResult, error) {
	return action.PreflightResult{Allowed: true, TargetVersion: "provider-version"}, nil
}

func TestSealIncludesProviderPreflightVersion(t *testing.T) {
	forEachStore(t, func(t *testing.T, e *env) {
		ex := providerVersionDispatch{e.deploy("deployment.rollback", domain.RiskR1)}
		rt := e.runtime(ex)
		e.observe("checkout:v2", 1, e.clock.now())
		rec := e.propose(rt, e.work(), ex.name, "checkout:v1")
		if rec.State != action.StateReady || rec.TargetVersion != "provider-version" {
			t.Fatalf("preflight provider version was not recorded: state=%s version=%q", rec.State, rec.TargetVersion)
		}
		p := rec.Plan
		p.TargetVersion = "some-other-version"
		p.Seal()
		if p.IntentHash == rec.IntentHash {
			t.Fatal("approval intent was unchanged after changing the provider version")
		}
	})
}

type healthObservation struct{ at time.Time }

func (h healthObservation) CurrentFact(context.Context, string, string, string, time.Time) (outcome.FactValue, bool, error) {
	return outcome.FactValue{Value: "ok", ObservedAt: h.at}, true, nil
}

func TestProductionEffectRequiresEvidenceAfterDispatch(t *testing.T) {
	forEachStore(t, func(t *testing.T, e *env) {
		ex := e.deploy("deployment.rollback", domain.RiskR1)
		rt := e.runtime(ex)
		rt.RequireEffectVerification = true
		rt.Outcomes.States = healthObservation{e.clock.now()}
		e.observe("checkout:v2", 1, e.clock.now())
		e.clock.add(time.Second)
		rec, err := rt.Propose(e.ctx, action.ProposeRequest{TenantID: e.tn, WorkID: e.work(), Generation: 1, Name: ex.name,
			Target: target, Args: json.RawMessage(`{"to_image":"checkout:v1"}`), ProposedBy: "work-owner",
			Effect: &outcome.Spec{AllOf: []outcome.Objective{{ID: "health", Kind: outcome.KindState,
				State: &outcome.StateExpr{Predicate: "health", Equals: "ok"}}}}})
		if err != nil {
			t.Fatal(err)
		}
		if got, err := rt.Execute(e.ctx, e.tn, rec.ID); err != nil || got.State != action.StateApplied {
			t.Fatalf("execute: %s %v", got.State, err)
		}
		deadline := e.clock.now().Add(time.Minute)
		if got, err := rt.VerifyEffect(e.ctx, e.tn, rec.ID, deadline); err != nil || got.State != action.StateVerifying {
			t.Fatalf("pre-dispatch health verified the effect: %s %v", got.State, err)
		}
		e.clock.add(time.Second)
		rt.Outcomes.States = healthObservation{e.clock.now()}
		if got, err := rt.VerifyEffect(e.ctx, e.tn, rec.ID, deadline); err != nil || got.State != action.StateVerified {
			t.Fatalf("fresh health did not verify the effect: %s %v", got.State, err)
		}
	})
}

func (simulatedDispatch) Execute(context.Context, action.Plan, string) (json.RawMessage, error) {
	return json.RawMessage(`{"validated":true}`), action.ErrSimulated
}

type lostReplyDispatch struct{ *fakeDeploy }

func (f lostReplyDispatch) Execute(ctx context.Context, p action.Plan, key string) (json.RawMessage, error) {
	if _, err := f.fakeDeploy.Execute(ctx, p, key); err != nil {
		return nil, err
	}
	return nil, errors.New("provider response was lost")
}

func TestRecoverySweepResumesPersistedUnknownEffect(t *testing.T) {
	forEachStore(t, func(t *testing.T, e *env) {
		ex := lostReplyDispatch{e.deploy("deployment.rollback", domain.RiskR1)}
		rt := e.runtime(ex)
		e.observe("checkout:v2", 1, e.clock.now())
		r := e.propose(rt, e.work(), ex.name, "checkout:v1")
		got, err := rt.Execute(e.ctx, e.tn, r.ID)
		if err != nil || got.State != action.StateEffectUnknown {
			t.Fatalf("execute: %s %v", got.State, err)
		}
		e.clock.add(time.Minute + time.Second)
		replica := e.runtime(ex)
		n, err := replica.RecoverStale(e.ctx, time.Minute, 50)
		got, readErr := e.store.GetAction(e.ctx, e.tn, r.ID)
		if n < 1 || err != nil || readErr != nil || got.State != action.StateApplied || ex.callCount() != 1 {
			t.Fatalf("recovery: count=%d state=%s calls=%d errors=%v %v", n, got.State, ex.callCount(), err, readErr)
		}
	})
}

func TestRecoverySweepVerifiesEffectAfterWorkCancellation(t *testing.T) {
	forEachStore(t, func(t *testing.T, e *env) {
		ex := lostReplyDispatch{e.deploy("deployment.rollback", domain.RiskR1)}
		rt := e.runtime(ex)
		e.observe("checkout:v2", 1, e.clock.now())
		wid := e.work()
		r := e.propose(rt, wid, ex.name, "checkout:v1")
		got, err := rt.Execute(e.ctx, e.tn, r.ID)
		if err != nil || got.State != action.StateEffectUnknown {
			t.Fatalf("execute: %s %v", got.State, err)
		}
		cancelled := work.StatusCancelled
		if _, err := e.store.ApplyWork(e.ctx, work.Mutation{TenantID: e.tn, WorkID: wid, Status: &cancelled,
			ActorType: "user", ActorID: "operator", Now: e.clock.now()}); err != nil {
			t.Fatal(err)
		}
		replica := e.runtime(ex)
		replica.RequireEffectVerification = true
		for range 2 {
			e.clock.add(time.Minute + time.Second)
			if _, err := replica.RecoverStale(e.ctx, time.Minute, 50); err != nil {
				t.Fatal(err)
			}
		}
		got, err = e.store.GetAction(e.ctx, e.tn, r.ID)
		if err != nil || got.State != action.StateVerified || ex.callCount() != 1 {
			t.Fatalf("orphaned result: state=%s writes=%d err=%v", got.State, ex.callCount(), err)
		}
	})
}

func TestProviderSimulationCannotVerify(t *testing.T) {
	forEachStore(t, func(t *testing.T, e *env) {
		f := simulatedDispatch{e.deploy("deployment.rollback", domain.RiskR1)}
		rt := e.runtime(f)
		e.observe("checkout:v2", 1, e.clock.now())
		r := e.propose(rt, e.work(), f.name, "checkout:v1")
		got, err := rt.Execute(e.ctx, e.tn, r.ID)
		if err != nil || got.State != action.StateFailed || !got.DryRun || got.DispatchClass != action.Simulated || got.MayHaveDispatched {
			t.Fatalf("provider simulation: %s dry-run=%v dispatch class=%q may have applied=%v %v", got.State, got.DryRun, got.DispatchClass, got.MayHaveDispatched, err)
		}
		if _, err := rt.VerifyEffect(e.ctx, e.tn, r.ID, e.clock.now()); !errors.Is(err, action.ErrInvalidState) {
			t.Fatalf("provider simulation accepted for verification: %v", err)
		}
	})
}

func (f *timedDispatch) Descriptor() action.Descriptor {
	d := f.fakeDeploy.Descriptor()
	d.Timeout = 5 * time.Minute
	return d
}

func (f *timedDispatch) Execute(ctx context.Context, p action.Plan, key string) (json.RawMessage, error) {
	close(f.started)
	select {
	case <-f.release:
		return f.fakeDeploy.Execute(ctx, p, key)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestReconcileLeavesLiveDispatchInFlight(t *testing.T) {
	forEachStore(t, func(t *testing.T, e *env) {
		f := &timedDispatch{fakeDeploy: e.deploy("deployment.rollback", domain.RiskR1), started: make(chan struct{}), release: make(chan struct{})}
		rt := e.runtime(f)
		e.observe("checkout:v2", 1, e.clock.now())
		r := e.propose(rt, e.work(), f.name, "checkout:v1")
		done := make(chan error, 1)
		go func() {
			_, err := rt.Execute(e.ctx, e.tn, r.ID)
			done <- err
		}()
		select {
		case <-f.started:
		case err := <-done:
			t.Fatalf("dispatch ended before the executor started: %v", err)
		}
		e.clock.add(3 * time.Minute)
		observed, reconcileErr := rt.Reconcile(e.ctx, e.tn, r.ID)
		_, sweepErr := rt.RecoverStale(e.ctx, time.Minute, 50)
		afterSweep, readErr := e.store.GetAction(e.ctx, e.tn, r.ID)
		close(f.release)
		executeErr := <-done
		if reconcileErr == nil || observed.State != action.StateDispatched || sweepErr != nil ||
			afterSweep.State != action.StateDispatched || readErr != nil || executeErr != nil {
			t.Fatalf("reconcile returned %s %v, state after sweep %s (%v, %v), execute returned %v",
				observed.State, reconcileErr, afterSweep.State, sweepErr, readErr, executeErr)
		}
		settled, err := e.store.GetAction(e.ctx, e.tn, r.ID)
		if err != nil || settled.State != action.StateApplied {
			t.Fatalf("result was lost: %s %v", settled.State, err)
		}
	})
}

func TestRequireIndependentEffectEvidence(t *testing.T) {
	forEachStore(t, func(t *testing.T, e *env) {
		for _, available := range []bool{false, true} {
			e.clock.add(time.Second)
			ex := e.deploy("deployment.rollback", domain.RiskR1)
			ex.noInspect = !available
			rt := e.runtime(ex)
			rt.RequireEffectVerification = true
			e.observe("checkout:v2", 1, e.clock.now())
			r := e.propose(rt, e.work(), ex.name, "checkout:v1")
			if applied, err := rt.Execute(e.ctx, e.tn, r.ID); err != nil || applied.State != action.StateApplied {
				t.Fatalf("execute: %s %v", applied.State, err)
			}
			deadline := e.clock.now().Add(time.Minute)
			got, err := rt.VerifyEffect(e.ctx, e.tn, r.ID, deadline)
			if available {
				if err != nil || got.State != action.StateVerified {
					t.Fatalf("independent proof must verify: %s %v", got.State, err)
				}
				continue
			}
			if err != nil || got.State != action.StateVerifying || got.EffectEval == nil || got.EffectEval.Verdict != outcome.Inconclusive {
				t.Fatalf("without proof, expected VERIFYING with an inconclusive effect, got %+v %v", got.EffectEval, err)
			}
			e.clock.add(time.Minute)
			if expired, err := rt.VerifyEffect(e.ctx, e.tn, r.ID, deadline); err != nil || expired.State != action.StateDegraded {
				t.Fatalf("verification must degrade at deadline: %s %v", expired.State, err)
			}
		}
	})
}

func TestDispatchRechecksRuntimeAuthorization(t *testing.T) {
	forEachStore(t, func(t *testing.T, e *env) {
		for _, change := range []string{"allowlist", "scope"} {
			t.Run(change, func(t *testing.T) {
				e.clock.add(time.Second)
				ex := e.deploy("deployment.rollback", domain.RiskR1)
				rt := e.runtime(ex)
				rt.Allowed, rt.Scope = []string{ex.name}, []string{target}
				e.observe("checkout:v2", 1, e.clock.now())
				r := e.propose(rt, e.work(), ex.name, "checkout:v1")
				if change == "allowlist" {
					rt.Allowed = []string{"another.action"}
				} else {
					rt.Scope = []string{"deployment://prod/another"}
				}
				out, err := rt.Execute(e.ctx, e.tn, r.ID)
				_ = e.store.UnlockTarget(e.ctx, e.tn, r.LockKey(), r.ID)
				if !errors.Is(err, action.ErrPrecondition) || out.State != action.StateRejected || ex.callCount() != 0 {
					t.Fatalf("changed %s: state=%s err=%v executor calls=%d", change, out.State, err, ex.callCount())
				}
			})
		}
	})
}

// Simulate cancellation arriving after the dispatch intent commits but before
// the runtime invokes an external executor. The store itself remains real.
type cancelAfterDispatchStore struct {
	action.Store
	cancel        context.CancelFunc
	resultBounded bool
}

func (s *cancelAfterDispatchStore) UpdateAction(ctx context.Context, r action.Record, version int64) (action.Record, error) {
	if r.State == action.StateFailed || r.State == action.StateApplied {
		deadline, ok := ctx.Deadline()
		s.resultBounded = ok && time.Until(deadline) > 0 && time.Until(deadline) <= 30*time.Second
	}
	out, err := s.Store.UpdateAction(ctx, r, version)
	if err == nil && r.State == action.StateDispatched {
		s.cancel()
	}
	return out, err
}

func TestCancelledCallerCannotStartExecutor(t *testing.T) {
	forEachStore(t, func(t *testing.T, e *env) {
		ex := e.deploy("deployment.rollback", domain.RiskR1)
		rt := e.runtime(ex)
		e.observe("checkout:v2", 1, e.clock.now())
		r := e.propose(rt, e.work(), ex.name, "checkout:v1")
		ctx, cancel := context.WithCancel(e.ctx)
		defer cancel()
		store := &cancelAfterDispatchStore{Store: e.store, cancel: cancel}
		rt.Store = store
		out, err := rt.Execute(ctx, e.tn, r.ID)
		if ex.callCount() != 0 || !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled dispatch: calls=%d err=%v state=%s", ex.callCount(), err, out.State)
		}
		got, err := e.store.GetAction(e.ctx, e.tn, r.ID)
		if err != nil || got.State != action.StateFailed || got.DispatchClass != action.DefinitelyNotSent || !store.resultBounded {
			t.Fatalf("cancel result: state=%s class=%s bounded=%v err=%v", got.State, got.DispatchClass, store.resultBounded, err)
		}
	})
}

func TestCancelledWorkRefusesDispatchAndReleasesTarget(t *testing.T) {
	forEachStore(t, func(t *testing.T, e *env) {
		ex := e.deploy("deployment.rollback", domain.RiskR1)
		rt := e.runtime(ex)
		e.observe("checkout:v2", 1, e.clock.now())
		id := e.work()
		r := e.propose(rt, id, ex.name, "checkout:v1")
		w, err := e.store.GetWork(e.ctx, e.tn, id)
		if err != nil {
			t.Fatal(err)
		}
		cancelled := work.StatusCancelled
		if _, err := e.store.ApplyWork(e.ctx, work.Mutation{TenantID: e.tn, WorkID: id, ExpectedVersion: w.Version,
			ActorType: "user", ActorID: "operator", Status: &cancelled, Now: e.clock.now()}); err != nil {
			t.Fatal(err)
		}
		out, err := rt.Execute(e.ctx, e.tn, r.ID)
		if !errors.Is(err, action.ErrPrecondition) || out.State != action.StateRejected || ex.callCount() != 0 {
			t.Fatalf("cancelled Work dispatch: state=%s err=%v calls=%d", out.State, err, ex.callCount())
		}
		locked, _, err := e.store.LockTarget(e.ctx, e.tn, r.LockKey(), cpkit.NewID(), e.clock.now().Add(time.Minute), e.clock.now())
		if err != nil || !locked {
			t.Fatalf("refused dispatch retained target lock: %v", err)
		}
	})
}

func TestResultPersistenceHasIndependentDeadline(t *testing.T) {
	forEachStore(t, func(t *testing.T, e *env) {
		ex := e.deploy("deployment.rollback", domain.RiskR1)
		rt := e.runtime(ex)
		e.observe("checkout:v2", 1, e.clock.now())
		r := e.propose(rt, e.work(), ex.name, "checkout:v1")
		store := &cancelAfterDispatchStore{Store: e.store, cancel: func() {}}
		rt.Store = store
		out, err := rt.Execute(e.ctx, e.tn, r.ID)
		if err != nil || out.State != action.StateApplied || !store.resultBounded {
			t.Fatalf("result persistence: %s bounded=%v err=%v", out.State, store.resultBounded, err)
		}
	})
}
