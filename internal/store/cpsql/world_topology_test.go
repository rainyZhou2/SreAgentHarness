package cpsql

import (
	"testing"
	"time"

	"go-sre-harness/internal/world"
)

func TestWorldTopologyRelationLifetime(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		ctx, tn := t.Context(), tenant()
		at := func(sec int) time.Time { return t0.Add(time.Duration(sec) * time.Second) }
		put := func(start, end int) world.Relation {
			t.Helper()
			r := world.Relation{TenantID: tn, Source: "kubernetes", FromRef: "service://prod/a", Type: "backed_by", ToRef: "pod://prod/b", ObservedAt: at(start)}
			if end > 0 {
				v := at(end)
				r.ValidTo = &v
			}
			out, _, err := s.AssertRelation(ctx, r)
			if err != nil {
				t.Fatal(err)
			}
			return out
		}
		r := put(0, 90)
		check := func(validAt, knownAt, count int) {
			t.Helper()
			rows, err := s.RelationsAt(ctx, tn, []string{r.FromRef}, at(validAt), at(knownAt))
			if err != nil || len(rows) != count {
				t.Fatalf("visible at +%ds, known +%ds, want %d: %+v err %v", validAt, knownAt, count, rows, err)
			}
		}
		put(30, 120)
		put(15, 105)
		check(119, 119, 1)
		check(120, 120, 0)
		if err := s.RetractRelation(ctx, tn, r.FromRef, r.Type, r.ToRef, r.Source, at(50), at(55)); err != nil {
			t.Fatal(err)
		}
		put(40, 130)
		check(49, 60, 1)
		check(50, 54, 1)
		check(50, 55, 0)
		check(125, 125, 0)
		put(135, 225)
		put(52, 142)
		check(134, 150, 0)
		check(135, 150, 1)
		check(225, 225, 0)
		put(235, 0)
		put(250, 0)
		put(220, 310)
		check(230, 250, 0)
		check(1000, 1000, 1)
		if err := s.RetractRelation(ctx, tn, r.FromRef, r.Type, r.ToRef, r.Source, at(300), at(300)); err != nil {
			t.Fatal(err)
		}
		put(255, 345)
		check(300, 300, 0)
	})
}

func TestWorldTopologyFactLifetime(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		ctx, tn := t.Context(), tenant()
		put := func(start int) world.Fact {
			t.Helper()
			now := t0.Add(time.Duration(start) * time.Second)
			exp := now.Add(90 * time.Second)
			out, _, err := s.AssertFact(ctx, world.Fact{TenantID: tn, Source: "kubernetes", SubjectRef: "service://prod/a", Predicate: "ready_backends", Value: "1", ObservedAt: now, ExpiresAt: &exp})
			if err != nil {
				t.Fatal(err)
			}
			return out
		}
		f := put(0)
		put(30)
		late := put(15)
		if late.ID != f.ID || late.ExpiresAt == nil || !late.ExpiresAt.Equal(t0.Add(120*time.Second)) || late.ConfirmedAt == nil || !late.ConfirmedAt.Equal(t0.Add(30*time.Second)) {
			t.Fatalf("stale refresh %+v", late)
		}
		next := put(150)
		if next.ID == f.ID {
			t.Fatal("observation after expiry must preserve stale interval")
		}
		svc := world.Service{Store: s, Clock: func() time.Time { return t0.Add(180 * time.Second) }}
		snap, err := svc.Snapshot(ctx, world.SnapshotRequest{TenantID: tn, Subjects: []string{f.SubjectRef}, AsOf: t0.Add(140 * time.Second)})
		if err != nil || !snap.IsStale(f.ID) {
			t.Fatalf("freshness gap lost %+v err %v", snap, err)
		}
	})
}
