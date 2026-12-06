package orchestration

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"go-sre-harness/internal/quota"
	"go-sre-harness/internal/work"
)

func TestParentCancellationRecoversAcrossReopen(t *testing.T) {
	h := newHarness(t, "R1")
	h.withTemplates(incidentGraph()...)
	parent := h.create("incident-graph", nil)
	child, _, err := h.svc.CreateChild(h.ctx, ChildRequest{TenantID: parent.TenantID, ParentID: parent.ID, TemplateID: "leaf", IdempotencyKey: "manual-child"})
	if err != nil {
		t.Fatal(err)
	}
	linkedRun := func(w work.Work, key string) string {
		t.Helper()
		stage, _ := w.CurrentStage()
		runID, err := h.runs.ReserveRun(h.ctx, RunRequest{TenantID: w.TenantID, WorkID: w.ID, Generation: w.Generation, StageID: stage.ID, IdempotencyKey: key})
		if err != nil {
			t.Fatal(err)
		}
		active := work.StatusActive
		if _, err := h.store.ApplyWork(h.ctx, work.Mutation{TenantID: w.TenantID, WorkID: w.ID, ActorType: "system",
			Status: &active, Links: []work.RunLink{{RunID: runID, Role: work.RoleOwner, Generation: w.Generation, StageID: stage.ID}}}); err != nil {
			t.Fatal(err)
		}
		return runID
	}
	oldParentRun := linkedRun(parent, "old-parent")
	oldChildRun := linkedRun(child, "old-child")
	reserve := func(w work.Work) quota.Reservation {
		t.Helper()
		r, err := h.store.Reserve(h.ctx, quota.LeaseRequest{TenantID: w.TenantID, WorkID: w.ID,
			WorkGeneration: w.Generation,
			Resource:       quota.ResourceModelRun, Queue: quota.AnyQueue, Capacity: 5, Units: 1,
			DedupKey: fmt.Sprintf("coordinate:%s:%d", w.ID, w.Generation),
			TTL:      time.Minute, Owner: "test"})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	reserve(parent)
	// Persist only the command's Work update, as if the process stops
	// before sending the cancellation to Kernel or child Works.
	cancelled := work.StatusCancelled
	if _, err := h.store.ApplyWork(h.ctx, work.Mutation{TenantID: parent.TenantID, WorkID: parent.ID, ActorType: "user",
		Status: &cancelled, Command: &work.CommandRecord{Type: work.CmdCancel, Key: "cancel", RequestHash: "cancel"}}); err != nil {
		t.Fatal(err)
	}
	reopened, err := h.command(parent.ID, work.CmdReopen, nil)
	if err != nil {
		t.Fatal(err)
	}
	oldStage, _ := parent.CurrentStage()
	staleDriver := &driver{o: h.orch, w: parent}
	if _, err := staleDriver.spawnChild(h.ctx, oldStage, parent.Template.Graph.Children[0], nil); !errors.Is(err, work.ErrVersionConflict) {
		t.Errorf("revoked driver created a child after parent reopened: %v", err)
	}
	newParentRun := linkedRun(reopened, "new-parent")
	newHold := reserve(reopened)
	failing := &Reconciler{Store: h.store, Clock: h.clock.Now, Runs: &recoveryRuns{fakeRuns: h.runs, failCancel: true}, Log: quiet}
	failing.Sweep(h.ctx)
	h.clock.Add(6 * time.Second)
	// A new reconciler must retry the durable records left by the first.
	rec := &Reconciler{Store: h.store, Clock: h.clock.Now, Runs: h.runs}
	rec.Sweep(h.ctx)
	for _, id := range []string{oldParentRun, oldChildRun} {
		state, err := h.runs.RunState(h.ctx, parent.TenantID, id)
		if err != nil || !state.Terminal {
			t.Errorf("cancelled generation still running: %s %+v %v", id, state, err)
		}
	}
	state, err := h.runs.RunState(h.ctx, parent.TenantID, newParentRun)
	if err != nil || state.Terminal {
		t.Errorf("old cancellation touched reopened generation: %+v %v", state, err)
	}
	stateWork, err := h.store.GetWork(h.ctx, child.TenantID, child.ID)
	if err != nil || stateWork.Status != work.StatusCancelled {
		t.Errorf("child survived unreplayed parent cancellation: %s %v", stateWork.Status, err)
	}
	holds, err := h.store.ActiveReservations(h.ctx, parent.TenantID, 10)
	if err != nil || len(holds) != 1 || holds[0].ID != newHold.ID {
		t.Errorf("cancellation did not release exactly the old generation's hold: %+v %v", holds, err)
	}
}
