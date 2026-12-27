package cpsql

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/work"
)

func TestLifecycleCheckpoints(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		ctx, tn := t.Context(), tenant()
		add := func(tn string, state action.State) (work.Work, string) {
			n := newWork(tn, cpkit.NewID())
			n.Kind = work.KindRequest
			n.Template.Kind = work.KindRequest
			w, _, err := s.CreateWork(ctx, n)
			if err != nil {
				t.Fatal(err)
			}
			for _, status := range []work.Status{work.StatusActive, work.StatusVerifying} {
				w, err = s.ApplyWork(ctx, work.Mutation{TenantID: tn, WorkID: w.ID, ActorType: "system", Now: t0, Status: &status})
				if err != nil {
					t.Fatal(err)
				}
			}
			p := action.Plan{ID: cpkit.NewID(), TenantID: tn, WorkID: w.ID, Generation: w.Generation, ActionName: "route.change", ActionVersion: "1", TargetRef: "service://test/api", CreatedAt: t0, ExpiresAt: t0.Add(time.Hour)}
			p.Seal()
			_, _, err = s.CreateAction(ctx, action.Record{Plan: p, State: state, UpdatedAt: t0})
			if err != nil {
				t.Fatal(err)
			}
			return w, p.ID
		}
		w, id := add(tn, action.StateVerified)
		add(tn, action.StateVerified)
		add(tenant(), action.StateVerified)
		unverified, _ := add(tn, action.StateVerifying)
		scan := func(cursor LifecycleCursor) []LifecycleCursor {
			rows, err := s.PendingLifecycle(ctx, tn, []string{w.Template.ID}, t0.Add(-time.Hour), cursor, 1)
			if err != nil {
				t.Fatal(err)
			}
			return rows
		}
		first := scan(LifecycleCursor{})
		if len(first) != 1 {
			t.Fatal(first)
		}
		second := scan(first[0])
		if len(second) != 1 || second[0].WorkID == first[0].WorkID || first[0].WorkID == unverified.ID || second[0].WorkID == unverified.ID || len(scan(second[0])) != 0 {
			t.Fatal(second)
		}
		none, err := s.LifecycleCheckpoint(ctx, tn, w.ID)
		if err != nil || none.Seq != 0 || none.Now.IsZero() {
			t.Fatal(none, err)
		}
		save := func(prev int64, id string, closed bool) error {
			_, err := s.AppendLifecycle(ctx, w, id, "runner", prev, json.RawMessage(`{"phase":"claim"}`), closed)
			return err
		}
		if err := save(0, cpkit.NewID(), false); !errors.Is(err, work.ErrVersionConflict) {
			t.Fatal(err)
		}
		results := make(chan error, 8)
		for range 8 {
			go func() { results <- save(0, id, false) }()
		}
		won := 0
		for range 8 {
			if err := <-results; err == nil {
				won++
			} else if !errors.Is(err, work.ErrVersionConflict) {
				t.Fatal(err)
			}
		}
		if won != 1 {
			t.Fatal(won)
		}
		claim, err := s.LifecycleCheckpoint(ctx, tn, w.ID)
		if err != nil || claim.Seq == 0 || claim.At.IsZero() || claim.At.After(claim.Now) || claim.Closed || !json.Valid(claim.Payload) {
			t.Fatal(claim, err)
		}
		if err = save(claim.Seq, id, true); err != nil {
			t.Fatal(err)
		}
		if err = save(claim.Seq, id, false); !errors.Is(err, work.ErrVersionConflict) {
			t.Fatal(err)
		}
		done, err := s.LifecycleCheckpoint(ctx, tn, w.ID)
		if err != nil || !done.Closed || done.Seq <= claim.Seq {
			t.Fatal(done, err)
		}
		if err = save(done.Seq, id, false); !errors.Is(err, work.ErrVersionConflict) {
			t.Fatal(err)
		}
		page := scan(LifecycleCursor{})
		if len(page) != 1 || page[0].WorkID == w.ID || len(scan(page[0])) != 0 {
			t.Fatal(page)
		}
		fresh, err := s.GetWork(ctx, tn, w.ID)
		if err != nil || fresh.Version != w.Version || fresh.LastSeq != done.Seq {
			t.Fatal(fresh, err)
		}
	})
}
