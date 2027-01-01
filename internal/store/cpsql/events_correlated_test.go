package cpsql

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"go-sre-harness/internal/eventing"
	"go-sre-harness/internal/work"
)

func correlationClaims(t *testing.T, s *Store, tn string) (eventing.Rule, []eventing.Record) {
	t.Helper()
	rule := eventing.Rule{Name: "signal", Key: eventing.KeySubject, Match: eventing.Predicate{EventTypes: []string{"probe.observation"}}}
	if err := rule.Normalize(); err != nil {
		t.Fatal(err)
	}
	ids := make([]string, eventing.MaxBatch)
	for i := range ids {
		ids[i] = fmt.Sprintf("in-%d", i)
	}
	inputs := batchInputs(t, tn, ids...)
	for i := range inputs {
		inputs[i].Envelope.CorrelationID = ids[i]
		inputs[i].Options.RoutingVersion = rule.Version()
	}
	if _, err := s.AdmitEvents(t.Context(), inputs, t0); err != nil {
		t.Fatal(err)
	}
	claims, err := s.ClaimEvents(t.Context(), "worker", time.Minute, 0, len(inputs))
	if err != nil || len(claims) != len(inputs) {
		t.Fatal(len(claims), err)
	}
	return rule, claims
}

func workFromClaim(r eventing.Record) work.NewWork {
	n := newWork(r.Envelope.TenantID, "event:"+r.InboxID)
	n.SourceEvent = r.InboxID
	n.Goal.SubjectRefs = []string{r.Envelope.SubjectRef}
	n.Subjects = nil
	n.Template.Limits.MaxEventRate = 7
	return n
}

func TestCorrelatedBatchRollbackAndReclaim(t *testing.T) {
	runStoreContract(t, true, func(t *testing.T, s *Store) {
		ctx, tn := t.Context(), tenant()
		rule, claims := correlationClaims(t, s, tn)
		create := workFromClaim(claims[0])
		checkRollback := func(rows []eventing.Record, want error) {
			t.Helper()
			if decisions, err := s.CompleteCorrelated(ctx, rows, rule, &create, t0); decisions != nil || !errors.Is(err, want) {
				t.Fatalf("unexpected commit or error: %d %v, want %v", len(decisions), err, want)
			}
			for _, table := range []string{"work_correlations", "agent_works", "work_events", "work_outbox_messages", "event_correlation_decisions"} {
				var n int
				if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table).Scan(&n); err != nil || n != 0 {
					t.Fatalf("leaked %s: %d %v", table, n, err)
				}
			}
			var pending int
			if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM event_inbox WHERE processing_state='NEW' AND attempts=0").Scan(&pending); err != nil || pending != len(claims) {
				t.Fatal(pending, err)
			}
		}
		last := len(claims) - 1
		stale := slices.Clone(claims)
		stale[last].LeaseEpoch++
		checkRollback(stale, work.ErrLeaseLost)
		stale[last] = claims[last]
		stale[last].CanonicalDigest = "changed"
		checkRollback(stale, work.ErrLeaseLost)
		stale[last] = claims[last]
		stale[last].RoutingVersion = "different"
		checkRollback(stale, eventing.ErrRuleChanged)
		stale[last] = claims[last]
		stale[last].Envelope.TenantID = tenant()
		checkRollback(stale, eventing.ErrInvalid)
		if s.d == SQLite {
			for _, table := range []string{"work_events", "work_outbox_messages", "event_correlation_decisions"} {
				if _, err := s.db.ExecContext(ctx, "CREATE TRIGGER drop_row BEFORE INSERT ON "+table+" WHEN (SELECT count(*) FROM "+table+")=2 BEGIN SELECT RAISE(IGNORE); END"); err != nil {
					t.Fatal(err)
				}
				checkRollback(claims, eventing.ErrInvalid)
				if _, err := s.db.ExecContext(ctx, "DROP TRIGGER drop_row"); err != nil {
					t.Fatal(err)
				}
			}
		}
		if _, err := s.db.ExecContext(ctx, s.q("UPDATE event_inbox SET lease_until=? WHERE id=?"), s.t(t0.Add(-time.Hour)), claims[last].InboxID); err != nil {
			t.Fatal(err)
		}
		checkRollback(claims, work.ErrLeaseLost)
		fresh, ok, err := s.ClaimEvent(ctx, tn, claims[last].InboxID, "worker")
		if err != nil || !ok || fresh.LeaseEpoch != 2 {
			t.Fatal(ok, err)
		}
		checkRollback(claims, work.ErrLeaseLost)
		claims[last] = fresh
		decisions, err := s.CompleteCorrelated(ctx, claims, rule, &create, t0)
		if err != nil || len(decisions) != len(claims) {
			t.Fatal(len(decisions), err)
		}
		timeline, err := s.ListWorkEvents(ctx, tn, decisions[0].WorkID, 0, 100)
		if err != nil || len(timeline) != 9 || timeline[8].Type != "work.events_throttled" {
			t.Fatalf("timeline=%v err=%v", timeline, err)
		}
		for i, event := range timeline {
			if event.Seq != int64(i+1) || event.CausationID != claims[i].InboxID || i > 0 && i < 8 && event.CorrelationID != claims[i].Envelope.CorrelationID {
				t.Fatalf("position %d: %+v", i, event)
			}
		}
		if got, err := s.CompleteCorrelated(ctx, claims, rule, &create, t0); got != nil || err == nil {
			t.Fatal("accepted replay with stale claims")
		}
	})
}

func TestCorrelationCountersBeyondInt32(t *testing.T) {
	runStoreContract(t, true, func(t *testing.T, s *Store) {
		ctx, tn := t.Context(), tenant()
		rule, claims := correlationClaims(t, s, tn)
		create := workFromClaim(claims[0])
		if _, err := s.CompleteCorrelated(ctx, claims[:2], rule, &create, t0); err != nil {
			t.Fatal(err)
		}
		if _, err := s.db.ExecContext(ctx, s.q("UPDATE work_correlations SET hits=2147483647 WHERE tenant_id=?"), tn); err != nil {
			t.Fatal(err)
		}
		create = workFromClaim(claims[2])
		if _, err := s.CompleteCorrelated(ctx, claims[2:], rule, &create, t0); err != nil {
			t.Fatal(err)
		}
		var hits int64
		if err := s.db.QueryRowContext(ctx, s.q("SELECT hits FROM work_correlations WHERE tenant_id=?"), tn).Scan(&hits); err != nil || hits != 2147483647+int64(len(claims)-2) {
			t.Fatalf("hits=%d err=%v", hits, err)
		}
	})
}

func TestCorrelationWindowCannotRewindBehindAnotherReplica(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		ctx, tn := t.Context(), tenant()
		req := CorrelateRequest{TenantID: tn, GroupKey: "hot", Rule: "signal", Window: time.Minute, Now: t0,
			EventID: "first"}
		n := newWork(tn, "event:first")
		req.Create = &n
		w, decision, err := s.Correlate(ctx, req)
		if err != nil || decision != CorrCreated {
			t.Fatal(decision, err)
		}
		req.Create = nil
		for i, offset := range []time.Duration{50, 5, 80} {
			req.Now, req.EventID = t0.Add(offset*time.Second), fmt.Sprint(i)
			got, decision, err := s.Correlate(ctx, req)
			if err != nil || got.ID != w.ID || decision != CorrAttached {
				t.Fatalf("offset %d: work=%s decision=%s err=%v", offset, got.ID, decision, err)
			}
			if i == 1 {
				var seen, expires ts
				if err := s.db.QueryRowContext(ctx, s.q("SELECT last_seen,expires_at FROM work_correlations WHERE tenant_id=? AND group_key=?"), tn, req.GroupKey).Scan(&seen, &expires); err != nil ||
					!seen.T.Equal(t0.Add(50*time.Second)) || !expires.T.Equal(t0.Add(110*time.Second)) {
					t.Fatalf("window moved backwards: %v %v %v", seen.T, expires.T, err)
				}
			}
		}
	})
}

func TestConcurrentCorrelatedBatches(t *testing.T) {
	runStoreContract(t, true, func(t *testing.T, s *Store) {
		ctx, tn := t.Context(), tenant()
		rule, claims := correlationClaims(t, s, tn)
		var pool sync.WaitGroup
		start := make(chan struct{})
		for batch := range slices.Chunk(claims, 4) {
			pool.Go(func() {
				<-start
				create := workFromClaim(batch[0])
				if decisions, err := s.CompleteCorrelated(ctx, batch, rule, &create, t0); err != nil || len(decisions) != len(batch) {
					t.Errorf("batch: %d %v", len(decisions), err)
				}
			})
		}
		close(start)
		pool.Wait()
		var workID string
		var hits int
		if err := s.db.QueryRowContext(ctx, "SELECT work_id,hits FROM work_correlations").Scan(&workID, &hits); err != nil || hits != len(claims) {
			t.Fatal(workID, hits, err)
		}
		counts, wakes := map[string]int{}, map[string]bool{}
		for _, r := range claims {
			d, ok, err := s.GetDecision(ctx, tn, r.InboxID)
			if err != nil || !ok || d.WorkID != workID || d.RuleVersion != rule.Version() || d.Basis != "deterministic" || d.GroupKey != rule.WorkGroup(&r.Envelope) ||
				len(d.Candidates) != 1 || d.Candidates[0].WorkID != workID || !d.Candidates[0].Chosen {
				t.Fatal(d, ok, err)
			}
			counts[d.Decision]++
			if d.Decision == CorrThrottled {
				if len(d.Wakes) != 0 {
					t.Fatal("throttled notification woke work")
				}
				continue
			}
			if len(d.Wakes) != 1 || d.Wakes[0].WorkID != workID || wakes[d.Wakes[0].ID] {
				t.Fatalf("wake mismatch %+v", d.Wakes)
			}
			wakes[d.Wakes[0].ID] = true
		}
		if counts[CorrCreated] != 1 || counts[CorrAttached] != 7 || counts[CorrThrottled] != len(claims)-8 {
			t.Fatal(counts)
		}
		messages, err := s.ClaimOutbox(ctx, 64, time.Minute)
		if err != nil || len(messages) != len(wakes) {
			t.Fatal(len(messages), err)
		}
		for _, m := range messages {
			if !wakes[m.ID] || m.Attempt != 1 || m.TenantID != tn || workMessageID(t, m.Payload) != workID {
				t.Fatalf("unexpected outbox claim: %+v", m)
			}
			delete(wakes, m.ID)
		}
		if next, err := s.ClaimOutbox(ctx, 64, time.Minute); err != nil || len(next) != 0 {
			t.Fatal(len(next), err)
		}
		if w, err := s.GetWork(ctx, tn, workID); err != nil || w.Version != 9 || w.LastSeq != 9 {
			t.Fatal(w, err)
		}
		if audit, err := s.AuditInbox(ctx, "", 100); err != nil || audit.Completed != len(claims) || audit.MissingDecision+audit.MissingWake+audit.MissingWork != 0 {
			t.Fatalf("audit=%+v err=%v", audit, err)
		}
		for table, want := range map[string]int{"work_outbox_messages": 8, "work_events": 9, "agent_works": 1} {
			var count int
			if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table).Scan(&count); err != nil || count != want {
				t.Fatalf("%s count=%d want=%d err=%v", table, count, want, err)
			}
		}
	})
}
