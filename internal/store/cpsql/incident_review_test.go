package cpsql

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"go-sre-harness/internal/evidence"
	"go-sre-harness/internal/experience"
	"go-sre-harness/internal/work"
)

func TestIncidentReviewCAS(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		ctx := context.Background()
		w := mustCreate(t, s, tenant())
		ev, _, err := s.AddEvidence(ctx, evidence.Record{TenantID: w.TenantID, WorkID: w.ID, SourceType: evidence.SourceHuman, SourceRef: "review://1", Quality: evidence.QualityValid})
		if err != nil {
			t.Fatal(err)
		}
		for _, state := range []work.Status{work.StatusActive, work.StatusFailed} {
			w, err = s.ApplyWork(ctx, work.Mutation{TenantID: w.TenantID, WorkID: w.ID, ExpectedVersion: w.Version, Status: st(state), ActorID: "test", ActorType: "system", Now: t0})
			if err != nil {
				t.Fatal(err)
			}
		}
		src := experience.Source{Ledger: s}
		d, err := src.Read(ctx, w, t0, false)
		if err != nil {
			t.Fatal(err)
		}
		req := experience.Assessment{Fingerprint: d.Fingerprint, Review: experience.Review{Evidence: ev.ID, Truth: evidence.HypothesisKey("network")}}
		var wg sync.WaitGroup
		results := make(chan error, 2)
		for _, actor := range []string{"alice", "bob"} {
			wg.Add(1)
			go func() { defer wg.Done(); _, err := s.ReviewIncident(ctx, w, actor, req); results <- err }()
		}
		wg.Wait()
		a, b := <-results, <-results
		if a != nil && b != nil || !errors.Is(errors.Join(a, b), work.ErrVersionConflict) {
			t.Fatalf("review race %v %v", a, b)
		}
		prev, err := s.IncidentReview(ctx, w.TenantID, w.ID)
		if err != nil || prev == nil {
			t.Fatal(prev, err)
		}
		if seq, err := s.ReviewIncident(ctx, w, prev.Reviewer, req); err != nil || seq != prev.Seq {
			t.Fatal(seq, err)
		}
		if other, err := s.IncidentReview(ctx, tenant(), w.ID); err != nil || other != nil {
			t.Fatal("tenant leak")
		}
	})
}

func TestIncidentReportAcrossPages(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		tenantID := tenant()
		ctx := t.Context()
		for i := 0; i < 103; i++ {
			id := tenantID
			if i == 102 {
				id = tenant()
			}
			w := mustCreate(t, s, id)
			for _, state := range []work.Status{work.StatusActive, work.StatusFailed} {
				var err error
				w, err = s.ApplyWork(ctx, work.Mutation{TenantID: id, WorkID: w.ID, ExpectedVersion: w.Version, Status: st(state), ActorType: "system", ActorID: "test", Now: t0, ClearWake: true})
				if err != nil {
					t.Fatal(err)
				}
			}
		}
		q := experience.Query{Tenant: tenantID, Kind: work.KindIncident, Through: t0}
		result, err := s.IncidentReport(ctx, q)
		if err != nil || result.Incidents != 102 || result.Verified.Samples != 102 {
			t.Fatal(result, err)
		}
		q.Visible = func(experience.Sample) bool { return false }
		result, err = s.IncidentReport(ctx, q)
		if err != nil || result.Incidents != 0 {
			t.Fatal(result, err)
		}
	})
}

func TestScopedWorkPage(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		ctx := context.Background()
		w := mustCreate(t, s, tenant())
		n := newWork(w.TenantID, "mixed")
		n.Goal.SubjectRefs = append(n.Goal.SubjectRefs, "service://other/x")
		n.Now = t0.Add(time.Minute)
		if _, _, err := s.CreateWork(ctx, n); err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			patterns []string
			count    int
		}{
			{nil, 2}, {[]string{"*"}, 2}, {[]string{"service://prod/*"}, 1},
			{[]string{"service://prod/checkout"}, 1}, {[]string{"service://prod/checkout", "service://other/*"}, 2},
			{[]string{"service://prod/_*"}, 0}, {[]string{"service://Prod/*"}, 0},
		} {
			items, err := s.ListWorks(ctx, work.Filter{TenantID: w.TenantID, SubjectPatterns: tc.patterns})
			if err != nil || len(items) != tc.count || tc.count == 1 && items[0].ID != w.ID {
				t.Fatalf("%v matched %d: %v", tc.patterns, len(items), err)
			}
		}
	})
}
