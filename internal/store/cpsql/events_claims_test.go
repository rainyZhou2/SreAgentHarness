package cpsql

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"go-sre-harness/internal/eventing"
	"go-sre-harness/internal/work"
)

func inboxInput(t *testing.T, tenantID, id string, now time.Time) eventing.Envelope {
	t.Helper()
	e := eventing.Envelope{TenantID: tenantID, Source: "am", ID: id, Type: "alert.firing", SubjectRef: "service://prod/search", Payload: json.RawMessage(`{"size":9007199254740993,"key":"x"}`)}
	if err := e.Normalize(now); err != nil {
		t.Fatal(err)
	}
	return e
}

func TestInboxCanonicalRedeliveryAndLegacyPurge(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		ctx, tn := t.Context(), tenant()
		e := inboxInput(t, tn, "one", t0)
		first, fresh, err := s.InsertEvent(ctx, e, t0)
		if err != nil || !fresh {
			t.Fatal(fresh, err)
		}
		again := inboxInput(t, tn, "one", t0.Add(time.Hour))
		again.TraceID = "new"
		again.Payload = json.RawMessage(`{ "key":"x", "size":9007199254740993 }`)
		if err := again.Normalize(t0.Add(time.Hour)); err != nil {
			t.Fatal(err)
		}
		retry := func(want error) {
			t.Helper()
			got, fresh, err := s.InsertEvent(ctx, again, t0.Add(time.Hour))
			if fresh || !errors.Is(err, want) || err == nil && got.InboxID != first.InboxID {
				t.Fatalf("retry fresh=%t got=%+v err=%v want=%v", fresh, got, err, want)
			}
		}
		retry(nil)
		if _, err := s.db.ExecContext(ctx, s.q("UPDATE event_inbox SET canonical_digest=NULL WHERE id=?"), first.InboxID); err != nil {
			t.Fatal(err)
		}
		retry(nil)
		again.SubjectRef = "service://prod/different"
		retry(eventing.ErrConflict)
		again.SubjectRef = e.SubjectRef
		if err := s.MarkEvent(ctx, tn, first.InboxID, eventing.StateIgnored, "", "ignored", "", 1); err != nil {
			t.Fatal(err)
		}
		if _, err := s.PurgeEvents(ctx, t0.Add(time.Hour), InboxRetention{Payload: time.Minute}); err != nil {
			t.Fatal(err)
		}
		retry(nil)
		if _, err := s.db.ExecContext(ctx, s.q("UPDATE event_inbox SET canonical_digest=NULL WHERE id=?"), first.InboxID); err != nil {
			t.Fatal(err)
		}
		retry(eventing.ErrConflict)
	})
}

func TestInboxClaimFencedAcrossExpiry(t *testing.T) {
	runStoreContract(t, true, func(t *testing.T, s *Store) {
		ctx, tn := t.Context(), tenant()
		now := time.Now().UTC().Truncate(time.Microsecond).Add(-time.Minute)
		s.Clock = func() time.Time { return now }
		rec, _, err := s.InsertEvent(ctx, inboxInput(t, tn, "one", now), now)
		if err != nil {
			t.Fatal(err)
		}
		claim := func(owner string, n int) eventing.Record {
			t.Helper()
			rows, err := s.ClaimEvents(ctx, owner, time.Minute, 0, 64)
			if err != nil || len(rows) != n {
				t.Fatalf("claim rows=%v err=%v", rows, err)
			}
			if n == 0 {
				return eventing.Record{}
			}
			return rows[0]
		}
		stale := claim("a", 1)
		claim("b", 0)
		if stale.LeaseEpoch != 1 || stale.LeaseOwner != "a" || stale.LeaseUntil == nil {
			t.Fatalf("bad lease %+v", stale)
		}
		if err := s.MarkEvent(ctx, tn, rec.InboxID, eventing.StateProcessed, "", "ignored", "", 5); !errors.Is(err, work.ErrLeaseLost) {
			t.Fatalf("unfenced write=%v", err)
		}
		if _, err := s.db.ExecContext(ctx, s.q("UPDATE event_inbox SET lease_until=? WHERE id=?"), s.t(now.Add(-time.Second)), rec.InboxID); err != nil {
			t.Fatal(err)
		}
		live := claim("a", 1)
		if live.LeaseEpoch != 2 {
			t.Fatalf("stale epoch %+v", live)
		}
		if err := s.FailEvent(ctx, stale, 1, time.Second, "stale"); !errors.Is(err, work.ErrLeaseLost) {
			t.Fatalf("stale failure: %v", err)
		}
		if err := s.FailEvent(ctx, live, 1, time.Second, "retry"); err != nil {
			t.Fatal(err)
		}
		got, err := s.GetEvent(ctx, tn, rec.InboxID)
		if err != nil || got.State != eventing.StateDead || got.LeaseUntil != nil {
			t.Fatalf("dead=%+v err=%v", got, err)
		}
		claim("b", 0)
		if err := s.ReplayEvent(ctx, tn, rec.InboxID, "current"); err != nil {
			t.Fatal(err)
		}
		if err := s.ReplayEvent(ctx, tn, rec.InboxID, "current"); !errors.Is(err, work.ErrVersionConflict) {
			t.Fatalf("duplicate replay=%v", err)
		}
		next := claim("b", 1)
		if next.InboxID != rec.InboxID || next.LeaseEpoch != 3 || next.Attempts != 0 || next.RoutingVersion != "current" {
			t.Fatalf("replayed=%+v", next)
		}
	})
}

func TestInboxMultiWorkerNoDuplicateClaims(t *testing.T) {
	runStoreContract(t, true, func(t *testing.T, s *Store) {
		ctx, tn := t.Context(), tenant()
		for i := range 16 {
			if _, _, err := s.InsertEvent(ctx, inboxInput(t, tn, fmt.Sprint(i), t0), t0); err != nil {
				t.Fatal(err)
			}
		}
		rows := make(chan eventing.Record, 32)
		var wg sync.WaitGroup
		for i := range 8 {
			wg.Go(func() {
				recs, err := s.ClaimEvents(ctx, fmt.Sprint(i), time.Minute, 0, 4)
				if err != nil {
					t.Error(err)
					return
				}
				for _, r := range recs {
					rows <- r
				}
			})
		}
		wg.Wait()
		close(rows)
		seen := map[string]bool{}
		for r := range rows {
			if seen[r.InboxID] {
				t.Fatal("duplicate lease")
			}
			seen[r.InboxID] = true
		}
		if len(seen) != 16 {
			t.Fatalf("claims=%d", len(seen))
		}
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := s.ClaimEvents(cancelled, "x", time.Minute, 0, 4); !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled claim=%v", err)
		}
	})
}

func TestInboxAdmissionScopeAndRollback(t *testing.T) {
	runStoreContract(t, true, func(t *testing.T, s *Store) {
		ctx, tn := t.Context(), tenant()
		s.Clock = func() time.Time { return t0 }
		opts := EventAdmission{Tenant: eventing.IntakeLimits{MaxPending: 2, MaxConcurrent: 5}, Source: eventing.IntakeLimits{MaxPending: 1, MaxConcurrent: 2, BytesPerSecond: 10000, PerSecond: 2}}
		attempt := func(id, source string, want error) {
			t.Helper()
			e := inboxInput(t, tn, id, t0)
			e.Source = source
			_, _, err := s.AdmitEvent(ctx, e, t0, opts)
			if !errors.Is(err, want) {
				t.Fatalf("%s/%s err=%v want=%v", source, id, err, want)
			}
		}
		type window struct {
			start         ts
			events, bytes int64
		}
		current := func() window {
			t.Helper()
			var row window
			if err := s.db.QueryRowContext(ctx, s.q("SELECT window_start, events, bytes FROM event_intake_windows WHERE tenant_id=? AND source=''"), tn).Scan(&row.start, &row.events, &row.bytes); err != nil {
				t.Fatal(err)
			}
			return row
		}
		attempt("a", "one", nil)
		first := current()
		attempt("a", "one", nil)
		attempt("b", "one", eventing.ErrOverloaded)
		opts.Source.BytesPerSecond = 1
		attempt("c", "two", eventing.ErrOverloaded)
		if first.events != 1 || first.bytes < 1 || first != current() {
			t.Fatal("duplicate or rejected event changed the tenant allowance")
		}
		opts.Source.BytesPerSecond = 10000
		attempt("d", "two", nil)
		second := current()
		attempt("e", "three", eventing.ErrOverloaded)
		want := int64(2)
		if second.start.T.After(first.start.T) {
			want = 1
		}
		if second.start.T.Before(first.start.T) || second.events != want || second != current() {
			t.Fatalf("tenant windows first=%+v second=%+v", first, second)
		}
		var n int
		if err := s.db.QueryRowContext(ctx, s.q("SELECT count(*) FROM event_inbox WHERE tenant_id=?"), tn).Scan(&n); err != nil || n != 2 {
			t.Fatalf("accepted=%d err=%v", n, err)
		}
		if err := s.db.QueryRowContext(ctx, s.q("SELECT sum(events) FROM event_intake_windows WHERE tenant_id=? AND source<>''"), tn).Scan(&n); err != nil || n != 2 {
			t.Fatalf("charged=%d err=%v", n, err)
		}
		if s.d == Postgres {
			tx, err := s.db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			if err := s.intakeSlot(ctx, tx, tn, "locked", 1); err != nil {
				t.Fatal(err)
			}
			opts.Tenant = eventing.IntakeLimits{}
			opts.Source = eventing.IntakeLimits{MaxConcurrent: 1}
			attempt("slot", "locked", eventing.ErrOverloaded)
		}
	})
}

func TestInboxAdmissionRetryCannotReleaseAnotherClaim(t *testing.T) {
	runStoreContract(t, true, func(t *testing.T, s *Store) {
		ctx, tn := t.Context(), tenant()
		now := time.Now().UTC().Add(-time.Minute)
		e := inboxInput(t, tn, "ack", now)
		admit := func(owner, wantOwner string, wantEpoch int64, wantFresh bool) eventing.Record {
			t.Helper()
			rec, fresh, err := s.AdmitEvent(ctx, e, now, EventAdmission{Owner: owner})
			if err != nil || fresh != wantFresh || rec.LeaseEpoch != wantEpoch || rec.LeaseOwner != wantOwner || (rec.LeaseUntil == nil) != (wantOwner == "") {
				t.Fatalf("owner=%q fresh=%t lease=%q epoch=%d err=%v", owner, fresh, rec.LeaseOwner, rec.LeaseEpoch, err)
			}
			return rec
		}
		first := admit("request", "request", 1, true)
		admit("other", "request", 1, false)
		admit("request", "", 1, false)
		if _, ok, err := s.ClaimEvent(ctx, tn, first.InboxID, "request"); err != nil || !ok {
			t.Fatalf("takeover=%t err=%v", ok, err)
		}
		admit("request", "request", 2, false)
		if err := s.FailEvent(ctx, first, 1, time.Second, "stale"); !errors.Is(err, work.ErrLeaseLost) {
			t.Fatalf("original request was not fenced: %v", err)
		}
	})
}

func TestInboxAuditDetectsLostWakeAndDecision(t *testing.T) {
	runStoreContract(t, true, func(t *testing.T, s *Store) {
		ctx, tn := t.Context(), tenant()
		now := time.Now().UTC().Add(-time.Minute)
		rec, _, err := s.AdmitEvent(ctx, inboxInput(t, tn, "a", now), now, EventAdmission{Owner: "a"})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.CompleteEvent(ctx, rec, func(tx *Store) (eventing.Decision, string, error) {
			n := newWork(tn, "one")
			w, _, err := tx.CreateWork(ctx, n)
			return eventing.Decision{TenantID: tn, InboxID: rec.InboxID, WorkID: w.ID, Decision: CorrCreated}, eventing.StateProcessed, err
		}); err != nil {
			t.Fatal(err)
		}
		if _, _, err := s.InsertEvent(ctx, inboxInput(t, tn, "b", now), now); err != nil {
			t.Fatal(err)
		}
		first, err := s.AuditInbox(ctx, "", 1)
		if err != nil || first.Scanned != 1 || first.Next == "" || first.MissingDecision+first.MissingWake+first.MissingWork != 0 {
			t.Fatalf("first=%+v err=%v", first, err)
		}
		second, err := s.AuditInbox(ctx, first.Next, 1)
		if err != nil || second.Scanned != 1 || second.Pending+first.Pending != 1 || second.Completed+first.Completed != 1 || second.MissingDecision+second.MissingWake+second.MissingWork != 0 {
			t.Fatalf("second=%+v err=%v", second, err)
		}
		if _, err = s.db.ExecContext(ctx, s.q("DELETE FROM work_outbox_messages WHERE tenant_id=?"), tn); err != nil {
			t.Fatal(err)
		}
		audit, err := s.AuditInbox(ctx, "", 10)
		if err != nil || audit.MissingWake != 1 {
			t.Fatalf("missing wake %+v err=%v", audit, err)
		}
		if _, err = s.db.ExecContext(ctx, s.q("DELETE FROM event_correlation_decisions WHERE tenant_id=?"), tn); err != nil {
			t.Fatal(err)
		}
		audit, err = s.AuditInbox(ctx, "", 10)
		if err != nil || audit.MissingDecision != 1 || audit.Scanned != 2 {
			t.Fatalf("missing decision %+v err=%v", audit, err)
		}
	})
}

func TestInboxFencesStateTransitionsWithinLease(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		ctx, tn := t.Context(), tenant()
		rec, _, err := s.AdmitEvent(ctx, inboxInput(t, tn, "state", t0), t0, EventAdmission{Owner: "worker"})
		if err != nil {
			t.Fatal(err)
		}
		mismatch := rec
		mismatch.State = eventing.StateFailed
		if err := s.FailEvent(ctx, mismatch, 2, time.Second, "stale"); !errors.Is(err, work.ErrLeaseLost) {
			t.Fatalf("stale state accepted: %v", err)
		}
		if err := s.FailEvent(ctx, rec, 2, time.Second, "fail"); err != nil {
			t.Fatal(err)
		}
	})
}
