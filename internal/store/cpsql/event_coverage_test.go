package cpsql

import (
	"context"
	"errors"
	"testing"
	"time"

	"go-sre-harness/internal/eventing"
)

func TestEventCoverageFencingGapsAndRetention(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		ctx, tn := context.Background(), tenant()
		now := t0
		s.Clock = func() time.Time { return now }
		const source = "alerts"
		const subject = "service://prod/api"
		claim := func(owner string) eventing.SourceCheckpoint {
			t.Helper()
			cp, acquired, err := s.ClaimSourceCheckpoint(ctx, tn, source, owner, now, time.Minute)
			if err != nil || !acquired {
				t.Fatalf("claim %s: %v acquired=%v", owner, err, acquired)
			}
			return cp
		}
		observe := func(at time.Time, window time.Duration, wantN int, wantComplete bool) {
			t.Helper()
			result, err := s.CountEventWindow(ctx, eventing.WindowQuery{TenantID: tn, EventType: "alert.firing",
				SubjectRef: subject, Sources: []string{source}, At: at, Window: window, Freshness: time.Minute})
			if err != nil || result.Count != wantN || result.Complete != wantComplete {
				t.Fatalf("observe: %+v %v, want count=%d complete=%v", result, err, wantN, wantComplete)
			}
		}
		old := claim("old")
		now = now.Add(time.Minute + time.Second)
		current := claim("current")
		window := eventing.ClosedWindow{From: now.Add(-time.Minute), Through: now}
		if err := s.CommitSourceCoverage(ctx, old, "stale", window); !errors.Is(err, eventing.ErrSourceFenced) {
			t.Fatalf("stale owner: %v", err)
		}
		observe(now, time.Minute, 0, false)
		if err := s.CommitSourceCoverage(ctx, current, "complete", window); err != nil {
			t.Fatal(err)
		}
		observe(now, time.Minute, 0, true)
		event := eventing.Envelope{ID: "late", TenantID: tn, Source: source, Type: "alert.firing", SubjectRef: subject,
			OccurredAt: now.Add(-20 * time.Second), ObservedAt: now}
		rec, created, err := s.InsertEvent(ctx, event, now)
		if err != nil || !created {
			t.Fatalf("insert late event: %v created=%v", err, created)
		}
		observe(now, time.Minute, 1, false)
		if err := s.MarkEvent(ctx, tn, rec.InboxID, eventing.StateIgnored, "", "", "", 5); err != nil {
			t.Fatal(err)
		}
		if err := s.CommitSourceCoverage(ctx, claim("refetch"), "repair", window); err != nil {
			t.Fatal(err)
		}
		observe(now, time.Minute, 1, false)
		if _, err := s.PurgeEvents(ctx, now.Add(10*time.Second), InboxRetention{Record: time.Second}); err != nil {
			t.Fatal(err)
		}
		observe(now, time.Minute, 0, false)
		now = now.Add(45 * time.Second)
		next := eventing.ClosedWindow{From: now.Add(-10 * time.Second), Through: now}
		if err := s.CommitSourceCoverage(ctx, claim("next"), "new-segment", next); err != nil {
			t.Fatal(err)
		}
		observe(now, 45*time.Second, 0, false)
		observe(now, 10*time.Second, 0, true)
	})
}

func TestEventCoverageTracksRecordRetentionSeparatelyFromPayload(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		ctx, tn := context.Background(), tenant()
		s.Clock = func() time.Time { return t0 }
		e := eventing.Envelope{ID: "retention", TenantID: tn, Source: "alerts", Type: "alert.firing",
			SubjectRef: "service://prod/api", OccurredAt: t0.Add(-20 * time.Second), ObservedAt: t0}
		rec, _, err := s.InsertEvent(ctx, e, t0)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.MarkEvent(ctx, tn, rec.InboxID, eventing.StateIgnored, "", "", "", 5); err != nil {
			t.Fatal(err)
		}
		cp, claimed, err := s.ClaimSourceCheckpoint(ctx, tn, e.Source, "worker", t0, time.Minute)
		if err != nil || !claimed {
			t.Fatalf("claim: %v %v", claimed, err)
		}
		if err := s.CommitSourceCoverage(ctx, cp, "sealed", eventing.ClosedWindow{From: t0.Add(-time.Minute), Through: t0}); err != nil {
			t.Fatal(err)
		}
		q := eventing.WindowQuery{TenantID: tn, EventType: e.Type, SubjectRef: e.SubjectRef, Sources: []string{e.Source},
			At: t0, Window: time.Minute, Freshness: time.Minute}
		check := func(count int, complete bool) {
			t.Helper()
			res, err := s.CountEventWindow(ctx, q)
			if err != nil || res.Count != count || res.Complete != complete {
				t.Fatalf("count %+v, err %v, want %d, complete %v", res, err, count, complete)
			}
		}
		if _, err := s.PurgeEvents(ctx, t0.Add(time.Minute), InboxRetention{Payload: time.Second}); err != nil {
			t.Fatal(err)
		}
		check(1, true)
		if _, err := s.PurgeEvents(ctx, t0.Add(time.Minute), InboxRetention{Record: time.Second}); err != nil {
			t.Fatal(err)
		}
		check(0, false)
	})
}

func TestEventCoverageRequiresNewSealAfterSourceFailure(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		ctx, tn := context.Background(), tenant()
		s.Clock = func() time.Time { return t0 }
		const source = "alerts"
		claim := func() eventing.SourceCheckpoint {
			t.Helper()
			cp, acquired, err := s.ClaimSourceCheckpoint(ctx, tn, source, "worker", t0, time.Minute)
			if err != nil || !acquired {
				t.Fatalf("claim: %v %v", acquired, err)
			}
			return cp
		}
		sealed := eventing.ClosedWindow{From: t0.Add(-time.Minute), Through: t0}
		q := eventing.WindowQuery{TenantID: tn, EventType: "alert.firing", Sources: []string{source},
			At: t0.Add(5 * time.Second), Window: time.Minute, Freshness: time.Minute, AllowLag: true}
		check := func(complete bool) {
			t.Helper()
			result, err := s.CountEventWindow(ctx, q)
			if err != nil || result.Complete != complete {
				t.Fatalf("window=%+v err=%v want complete=%v", result, err, complete)
			}
		}
		if err := s.CommitSourceCoverage(ctx, claim(), "sealed", sealed); err != nil {
			t.Fatal(err)
		}
		check(true)
		if err := s.FailSourceCheckpoint(ctx, claim(), t0, "history source unavailable"); err != nil {
			t.Fatal(err)
		}
		check(false)
		if err := s.CommitSourceCheckpoint(ctx, claim(), "healthy-but-partial"); err != nil {
			t.Fatal(err)
		}
		check(false)
		if err := s.CommitSourceCoverage(ctx, claim(), "sealed-again", sealed); err != nil {
			t.Fatal(err)
		}
		check(true)
	})
}
