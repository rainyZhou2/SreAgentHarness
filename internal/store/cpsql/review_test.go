package cpsql

import (
	"context"
	"errors"
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/cpkit"
)

func TestReviewCompetitionAndTakeover(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		ctx, tn := context.Background(), tenant()
		add := func(tn string) action.Record {
			w := mustCreate(t, s, tn)
			p := action.Plan{ID: cpkit.NewID(), TenantID: tn, WorkID: w.ID, Generation: w.Generation, ActionName: "route.change", ActionVersion: "1", TargetRef: "service://test/api", CreatedAt: t0, ExpiresAt: t0.Add(time.Hour)}
			p.Seal()
			a, _, err := s.CreateAction(ctx, action.Record{Plan: p, State: action.StateWaitingApproval, UpdatedAt: t0})
			if err != nil {
				t.Fatal(err)
			}
			return a
		}
		a, b := add(tn), add(tn)
		add(tenant())
		first, err := s.PendingReviews(ctx, tn, "", 1)
		if err != nil || len(first) != 1 {
			t.Fatalf("first page %v %v", first, err)
		}
		next, err := s.PendingReviews(ctx, tn, first[0].ID, 10)
		if err != nil || len(next) != 1 || next[0].ID == first[0].ID || next[0].TenantID != tn || first[0].TenantID != tn {
			t.Fatalf("next page %v %v", next, err)
		}
		results := make(chan error, 8)
		for range 8 {
			go func() { _, err := s.ClaimReview(ctx, tn, a.ID, a.Version); results <- err }()
		}
		wins := 0
		for range 8 {
			if err := <-results; err == nil {
				wins++
			} else if !errors.Is(err, action.ErrVersionConflict) {
				t.Fatal(err)
			}
		}
		if wins != 1 {
			t.Fatalf("%d owners", wins)
		}
		held, err := s.GetAction(ctx, tn, a.ID)
		if err != nil || held.Version != a.Version+1 {
			t.Fatal(err)
		}
		if _, err := s.ClaimReview(ctx, tn, a.ID, held.Version); !errors.Is(err, action.ErrVersionConflict) {
			t.Fatal("live lease stolen", err)
		}
		page, err := s.PendingReviews(ctx, tn, "", 10)
		if err != nil || len(page) != 1 || page[0].ID != b.ID {
			t.Fatal("unrelated review blocked", err)
		}
		if _, err := s.db.ExecContext(ctx, s.q("UPDATE work_actions SET review_until=? WHERE tenant_id=? AND id=?"), s.t(time.Unix(1, 0)), tn, a.ID); err != nil {
			t.Fatal(err)
		}
		w, err := s.GetWork(ctx, tn, held.WorkID)
		if err != nil {
			t.Fatal(err)
		}
		held.State = action.StateRejected
		if _, err := s.UpdateReviewedAction(ctx, held, held.Version, w.Version); !errors.Is(err, action.ErrVersionConflict) {
			t.Fatal("expired review accepted", err)
		}
		fresh, err := s.ClaimReview(ctx, tn, a.ID, held.Version)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.UpdateReviewedAction(ctx, held, held.Version, w.Version); !errors.Is(err, action.ErrVersionConflict) {
			t.Fatal("old owner accepted", err)
		}
		fresh.State = action.StateRejected
		if _, err := s.UpdateReviewedAction(ctx, fresh, fresh.Version, w.Version+1); !errors.Is(err, action.ErrVersionConflict) {
			t.Fatal("work fence ignored", err)
		}
		if _, err := s.UpdateReviewedAction(ctx, fresh, fresh.Version, w.Version); err != nil {
			t.Fatal(err)
		}
		after, err := s.GetWork(ctx, tn, held.WorkID)
		if err != nil || after.Version != w.Version+1 || after.LastSeq != w.LastSeq+2 {
			t.Fatal("vote not atomically woken", err)
		}
		if _, err := s.ClaimReview(ctx, tn, a.ID, fresh.Version+1); !errors.Is(err, action.ErrVersionConflict) {
			t.Fatal("terminal action claimed", err)
		}
	})
}
