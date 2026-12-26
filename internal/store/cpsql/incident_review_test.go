package cpsql

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"go-sre-harness/internal/evidence"
	"go-sre-harness/internal/experience"
	"go-sre-harness/internal/projection/workview"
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

func TestWorkViewSnapshotIsConsistentAndReleasesConnection(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		w := mustCreate(t, s, tenant())
		want := errors.New("abort view")
		err := s.WithWorkView(ctx, func(ledger workview.Ledger) error {
			v, err := workview.Project(ctx, ledger, w.TenantID, w.ID, t0, func(string) bool { return true })
			if err != nil {
				return err
			}
			if v.Incident == nil || len(v.Incident.Handoff.Checks) == 0 {
				t.Fatalf("missing projection: %+v", v)
			}
			refs, err := ledger.GoalSubjectRefs(ctx, w.TenantID, w.ID)
			if err != nil || len(refs) != 1 || refs[0] != w.Goal.SubjectRefs[0] {
				t.Fatalf("snapshot subjects: %v, %v", refs, err)
			}
			if _, err := ledger.ListChildActions(ctx, w.TenantID, w.ID); err != nil {
				return err
			}
			if s.d == Postgres {
				_, err = s.ApplyWork(ctx, work.Mutation{TenantID: w.TenantID, WorkID: w.ID, ExpectedVersion: w.Version, Status: st(work.StatusActive), Now: t0, ActorID: "test", ActorType: "system"})
				if err != nil {
					return err
				}
				still, err := ledger.GetWork(ctx, w.TenantID, w.ID)
				if err != nil {
					return err
				}
				if still.Version != w.Version {
					t.Fatalf("saw concurrent commit in snapshot: %d -> %d", w.Version, still.Version)
				}
			}
			return want
		})
		if !errors.Is(err, want) {
			t.Fatal(err)
		}
		if _, err := s.GetWork(ctx, w.TenantID, w.ID); err != nil {
			t.Fatal(err)
		}
		cancel()
		if err := s.WithWorkView(ctx, func(workview.Ledger) error { return nil }); !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled snapshot: %v", err)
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

func TestIncidentCommandCommitsOneReceipt(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		w := mustCreate(t, s, tenant())
		cmd := work.CommandRecord{Key: "key", Type: work.CmdWake, RequestHash: "same"}
		m := work.Mutation{TenantID: w.TenantID, WorkID: w.ID, ExpectedVersion: w.Version, Command: &cmd, ActorType: "user", ActorID: "test", Now: t0,
			Events: []work.NewEvent{{Type: "work.woken"}}}
		var group sync.WaitGroup
		applied := make([]bool, 4)
		for i := range applied {
			group.Add(1)
			go func() {
				defer group.Done()
				got, changed, err := s.ApplyCommand(ctx, m)
				if err != nil || got.Version != w.Version+1 {
					t.Errorf("command version=%d, err=%v", got.Version, err)
				}
				applied[i] = changed
			}()
		}
		group.Wait()
		n := 0
		for _, changed := range applied {
			if changed {
				n++
			}
		}
		prev, _, replay, err := s.IncidentCauseTarget(ctx, w.TenantID, w.ID, cmd.Key, cmd.RequestHash)
		if n != 1 || err != nil || !replay || prev.Version != w.Version+1 {
			t.Fatalf("applied=%d, replay=%v, version=%d, err=%v", n, replay, prev.Version, err)
		}
		if _, _, _, err := s.IncidentCauseTarget(ctx, w.TenantID, w.ID, cmd.Key, "changed"); !errors.Is(err, work.ErrIdempotencyConflict) {
			t.Fatal(err)
		}
	})
}

func TestIncidentReviewRechecksExpiryUnderLock(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		ctx := t.Context()
		w := mustCreate(t, s, tenant())
		until := t0.Add(time.Hour)
		ev, _, err := s.AddEvidence(ctx, evidence.Record{TenantID: w.TenantID, WorkID: w.ID, SourceType: evidence.SourceHuman, SourceRef: "review://2", Quality: evidence.QualityValid, CapturedAt: t0, ExpiresAt: &until})
		if err != nil {
			t.Fatal(err)
		}
		for _, status := range []work.Status{work.StatusActive, work.StatusFailed} {
			w, err = s.ApplyWork(ctx, work.Mutation{TenantID: w.TenantID, WorkID: w.ID, Status: &status, ActorType: "system", ActorID: "test", Now: t0})
			if err != nil {
				t.Fatal(err)
			}
		}
		sample, err := (experience.Source{Ledger: s}).Read(ctx, w, t0, false)
		if err != nil {
			t.Fatal(err)
		}
		req := experience.Assessment{Fingerprint: sample.Fingerprint, Review: experience.Review{Evidence: ev.ID, Truth: evidence.HypothesisKey("cause")}}
		if err := sample.ValidateReview(req.Review); err != nil {
			t.Fatal(err)
		}
		s.Clock = func() time.Time { return until }
		if _, err := s.ReviewIncident(ctx, w, "alice", req); !errors.Is(err, work.ErrInvalid) {
			t.Fatalf("expired proof %v", err)
		}
	})
}
