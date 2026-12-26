package cpsql

import (
	"errors"
	"testing"
	"time"

	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/work"
)

func TestImprovementDeadlineCASAndAcceptance(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		ctx := t.Context()
		tn := tenant()
		src := mustCreate(t, s, tn)
		src, err := s.ApplyWork(ctx, work.Mutation{TenantID: tn, WorkID: src.ID, Status: st(work.StatusCancelled), ActorType: "system", ActorID: "test", Now: t0})
		if err != nil {
			t.Fatal(err)
		}
		s.Clock = func() time.Time { return t0 }
		due := t0.Add(time.Hour)
		n := newWork(tn, "fix")
		n.Goal.Labels = map[string]string{"source_work": src.ID, "improvement": "true", "priority": "high", "owner": "ops"}
		n.Goal.Success = &outcome.Spec{AllOf: []outcome.Objective{{ID: "ready", Kind: outcome.KindState, State: &outcome.StateExpr{Predicate: "ready", Equals: "true"}}}}
		n.Goal.Deadline = &due
		created, err := s.CreateImprovements(ctx, src, []work.NewWork{n})
		if err != nil {
			t.Fatal(err)
		}
		w := created[0]
		for _, status := range []work.Status{work.StatusActive, work.StatusVerifying} {
			w, err = s.ApplyWork(ctx, work.Mutation{TenantID: tn, WorkID: w.ID, Status: &status, ActorType: "system", ActorID: "test", Now: t0})
			if err != nil {
				t.Fatal(err)
			}
		}
		if _, err := s.ApplyWork(ctx, work.Mutation{TenantID: tn, WorkID: w.ID, Status: st(work.StatusSucceeded), ActorType: "system", ActorID: "test", Now: t0, Outcome: &outcome.Evaluation{SpecHash: "human", Verdict: outcome.Satisfied, RawVerdict: outcome.Satisfied, EvaluatedAt: t0}}); !errors.Is(err, work.ErrInvalid) {
			t.Fatalf("human-only acceptance: %v", err)
		}
		s.Clock = func() time.Time { return due }
		batch, err := s.DueImprovements(ctx, due)
		if err != nil || len(batch) != 1 || batch[0].ID != w.ID {
			t.Fatalf("due batch %v %v", batch, err)
		}
		res := make(chan error, 2)
		for range 2 {
			go func() { _, err := s.ApplyWork(ctx, w.HoldImprovement(due)); res <- err }()
		}
		a, b := <-res, <-res
		if (a == nil) == (b == nil) || !errors.Is(errors.Join(a, b), work.ErrVersionConflict) {
			t.Fatalf("concurrent escalation: %v %v", a, b)
		}
		if batch, err := s.DueImprovements(ctx, due); err != nil || len(batch) != 0 {
			t.Fatalf("already escalated: %v %v", batch, err)
		}
	})
}
