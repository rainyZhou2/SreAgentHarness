package cpsql

import (
	"context"
	"errors"
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/work"
)

func TestAncestorCancelRevokesDescendantAuthorityAfterReopen(t *testing.T) {
	runStoreContract(t, true, func(t *testing.T, s *Store) {
		ctx, tn := context.Background(), tenant()
		root := mustCreate(t, s, tn)
		child, _, err := s.CreateChild(ctx, work.NewChild{ParentID: root.ID, Work: newWork(tn, cpkit.NewID())})
		if err != nil {
			t.Fatal(err)
		}
		leaf, _, err := s.CreateChild(ctx, work.NewChild{ParentID: child.ID, Work: newWork(tn, cpkit.NewID())})
		if err != nil {
			t.Fatal(err)
		}
		now := time.Now().UTC()
		stage, _ := leaf.CurrentStage()
		runID := cpkit.NewID()
		leaf, err = s.ApplyWork(ctx, work.Mutation{TenantID: tn, WorkID: leaf.ID, ActorType: "system",
			Status: st(work.StatusActive), Links: []work.RunLink{{RunID: runID, Role: work.RoleOwner, StageID: stage.ID, Generation: leaf.Generation}}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.ClaimDueWorks(ctx, "test-worker", now.Add(time.Second), time.Minute, 200); err != nil {
			t.Fatal(err)
		}
		leaf, err = s.GetWork(ctx, tn, leaf.ID)
		if err != nil || leaf.LeaseEpoch == 0 {
			t.Fatalf("leaf not claimed: %v", err)
		}
		pending := readyAction(t, s, leaf)
		root, err = s.ApplyWork(ctx, work.Mutation{TenantID: tn, WorkID: root.ID, ActorType: "user",
			Status: st(work.StatusCancelled)})
		if err != nil {
			t.Fatal(err)
		}
		next := root.Generation + 1
		if _, err := s.ApplyWork(ctx, work.Mutation{TenantID: tn, WorkID: root.ID, ActorType: "user",
			Status: st(work.StatusActive), Generation: &next, Command: &work.CommandRecord{Key: "reopen", RequestHash: "reopen", Type: work.CmdReopen}}); err != nil {
			t.Fatal(err)
		}
		if _, _, err := s.CreateChild(ctx, work.NewChild{ParentID: leaf.ID, Work: newWork(tn, cpkit.NewID())}); !errors.Is(err, work.ErrInvalid) {
			t.Errorf("revoked leaf created a child: %v", err)
		}

		req := work.RunActivation{TenantID: tn, WorkID: leaf.ID, RunID: runID, Generation: leaf.Generation,
			StageID: stage.ID, LeaseOwner: "test-worker", LeaseEpoch: leaf.LeaseEpoch, ExpectedVersion: leaf.Version}
		if err := s.CheckRunActivation(ctx, req); err == nil {
			t.Error("revoked leaf authorized activation")
		}
		if _, err := dispatchAction(s, pending); !errors.Is(err, action.ErrPrecondition) {
			t.Errorf("revoked leaf dispatched action: %v", err)
		}
		reservation := lease(tn, leaf.ID, "leaf-model-slot", 1, 5)
		reservation.WorkGeneration = leaf.Generation
		if _, err := s.Reserve(ctx, reservation); !errors.Is(err, work.ErrInvalid) {
			t.Errorf("revoked leaf reserved a model slot: %v", err)
		}
		pendingRevocations, err := s.PendingWorkRevocations(ctx, tn, root.ID, root.Generation, 10)
		if err != nil || len(pendingRevocations) != 3 {
			t.Fatalf("durable revocations: %+v, err=%v", pendingRevocations, err)
		}
		for _, revocation := range pendingRevocations {
			if err := s.CloseRevokedWork(ctx, revocation); err != nil {
				t.Fatal(err)
			}
			if err := s.CompleteWorkRevocation(ctx, revocation); err != nil {
				t.Fatal(err)
			}
		}
		gotRoot, err := s.GetWork(ctx, tn, root.ID)
		if err != nil || gotRoot.Status != work.StatusActive || gotRoot.Generation != next {
			t.Fatalf("reopened root changed: %v, err=%v", gotRoot, err)
		}
		gotLeaf, err := s.GetWork(ctx, tn, leaf.ID)
		if err != nil || gotLeaf.Status != work.StatusCancelled {
			t.Fatalf("revoked leaf not closed: %v, err=%v", gotLeaf, err)
		}
	})
}
