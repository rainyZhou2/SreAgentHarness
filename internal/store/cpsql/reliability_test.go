package cpsql

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go-sre-harness/internal/impact"
	"go-sre-harness/internal/reliability"
	"go-sre-harness/internal/work"
)

func TestServiceWindow(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		ctx, tn := t.Context(), tenant()
		start := time.Date(2024, 11, 4, 12, 0, 0, 0, time.UTC)
		w := reliability.Window{Service: "service://prod/chat", Start: start, TargetPPM: 999000, Source: "edge-v1", Measurement: reliability.Measurement{Traffic: reliability.Traffic{Requests: 40, Good: 39}}}
		var wg sync.WaitGroup
		var inserted atomic.Int32
		for range 6 {
			wg.Go(func() {
				ok, err := s.PutServiceWindow(ctx, tn, "alice", w)
				if err != nil {
					t.Error(err)
				}
				if ok {
					inserted.Add(1)
				}
			})
		}
		wg.Wait()
		if inserted.Load() != 1 {
			t.Fatal(inserted.Load())
		}
		w.Start = w.Start.In(time.FixedZone("UTC+8", 8*3600))
		if created, err := s.PutServiceWindow(ctx, tn, "bob", w); err != nil || created {
			t.Fatal(created, err)
		}
		w.Good++
		if _, err := s.PutServiceWindow(ctx, tn, "bob", w); !errors.Is(err, work.ErrIdempotencyConflict) {
			t.Fatal(err)
		}
		if _, err := s.PutServiceWindow(ctx, tenant(), "bob", w); err != nil {
			t.Fatal(err)
		}
		w.Start = start.Add(time.Hour)
		if _, err := s.PutServiceWindow(ctx, tn, "bob", w); err != nil {
			t.Fatal(err)
		}
		for _, id := range []string{"r1", "r2", "r3"} {
			c := impact.Change{ID: id, TenantID: tn, AffectedSubjects: []string{w.Service}, Source: "gitops", Category: impact.CategoryRelease, StartedAt: start}
			if id == "r2" {
				c.AffectedSubjects = append(c.AffectedSubjects, "service://prod/secret")
			}
			if id == "r3" {
				c.StartedAt = w.Start
			}
			if _, _, err := s.RecordChange(ctx, c); err != nil {
				t.Fatal(err)
			}
		}
		p := reliability.Period{Service: w.Service, From: start, Until: w.Start}
		r, err := s.ServiceReliability(ctx, tn, p, func(ref string) bool { return ref == w.Service })
		if err != nil || r.Metrics.Requests != 40 || r.Metrics.Good != 39 || r.Hours != 1 || len(r.Releases) != 1 || r.Releases[0].ChangeID != "r1" {
			t.Fatalf("%+v %v", r, err)
		}
		if _, err := s.ServiceReliability(ctx, tn, p, nil); err == nil {
			t.Fatal("nil scope")
		}
		p.Until = start.Add(32 * 24 * time.Hour)
		if _, err := s.ServiceReliability(ctx, tn, p, func(string) bool { return true }); err == nil {
			t.Fatal("unbounded period")
		}
	})
}
