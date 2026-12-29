package orchestration

import (
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/work"
)

func TestLateSchedulerPassCannotDispatch(t *testing.T) {
	h := newHarness(t, domain.RiskR1)
	h.orch.MaxStepsPerClaim = 1
	w := h.create("mitigate", nil)
	h.tick(5)
	h.runs.finishAll(rcaResult, true)
	for range 12 {
		h.tick(1)
		acts, err := h.store.ListActions(h.ctx, w.TenantID, w.ID)
		if err != nil {
			t.Fatal(err)
		}
		if len(acts) == 1 && acts[0].State == action.StateReady {
			break
		}
	}
	claim := func() work.Work {
		t.Helper()
		got, err := h.store.ClaimQueue(h.ctx, h.orch.Owner, w.Queue, h.clock.Now(), time.Minute, 1)
		if err != nil || len(got) != 1 || CurrentActionID(got[0]) == "" {
			t.Fatalf("claim ready action returned %d works: %v", len(got), err)
		}
		return got[0]
	}
	first := claim()
	h.clock.Add(time.Minute + time.Second)
	second := claim()
	for _, mode := range []string{"dispatch", "dry-run", "refusal"} {
		h.acts.DryRun = mode == "dry-run"
		if mode == "refusal" {
			h.acts.Allowed = []string{"disabled"}
		}
		h.orch.process(h.ctx, first)
		rec, err := h.store.GetAction(h.ctx, w.TenantID, CurrentActionID(second))
		if err != nil || rec.State != action.StateReady || h.exec.calls != 0 {
			t.Fatalf("stale %s: calls=%d state=%s err=%v", mode, h.exec.calls, rec.State, err)
		}
	}
	h.acts.Allowed = nil
	h.orch.process(h.ctx, second)
	if h.exec.calls != 1 {
		t.Fatalf("current pass dispatched %d times", h.exec.calls)
	}
}

func TestSchedulerConflictPreservesConcurrentSchedule(t *testing.T) {
	h := newHarness(t, domain.RiskR1)
	h.orch.defaults()
	w := h.create("mitigate", nil)
	claimed, err := h.store.ClaimDueWorks(h.ctx, h.orch.Owner, h.clock.Now(), time.Minute, 1)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("claim returned %d works: %v", len(claimed), err)
	}
	later := h.clock.Now().Add(time.Hour)
	if _, err := h.store.ApplyWork(h.ctx, work.Mutation{TenantID: w.TenantID, WorkID: w.ID,
		ActorType: "system", ExpectedVersion: w.Version, WakeAt: &later}); err != nil {
		t.Fatal(err)
	}
	h.orch.process(h.ctx, claimed[0])
	got, err := h.store.GetWork(h.ctx, w.TenantID, w.ID)
	if err != nil || got.LeaseOwner != "" || got.WakeAt == nil || !got.WakeAt.Equal(later) {
		t.Fatalf("schedule changed on conflict: lease=%q wake=%v err=%v", got.LeaseOwner, got.WakeAt, err)
	}
}

func TestLateSchedulerPassCannotReleaseNewLease(t *testing.T) {
	h := newHarness(t, domain.RiskR1)
	h.orch.defaults()
	w := h.create("mitigate", nil)
	claim := func() work.Work {
		t.Helper()
		got, err := h.store.ClaimQueue(h.ctx, h.orch.Owner, w.Queue, h.clock.Now(), time.Minute, 1)
		if err != nil || len(got) != 1 || got[0].ID != w.ID {
			t.Fatalf("claim returned %d works: %v", len(got), err)
		}
		return got[0]
	}
	first := claim()
	h.clock.Add(time.Minute + time.Second)
	second := claim()
	h.orch.process(h.ctx, first)
	current, err := h.store.GetWork(h.ctx, w.TenantID, w.ID)
	if err != nil {
		t.Fatal(err)
	}
	if current.Version != second.Version || current.LeaseOwner != second.LeaseOwner ||
		current.LeaseUntil == nil || !current.LeaseUntil.Equal(*second.LeaseUntil) || h.runs.started() != 0 {
		t.Fatalf("late pass changed Work: version=%d owner=%q until=%v runs=%d", current.Version, current.LeaseOwner, current.LeaseUntil, h.runs.started())
	}
	h.orch.process(h.ctx, second)
	if h.runs.started() != 1 {
		t.Fatalf("current pass started %d runs", h.runs.started())
	}
}
