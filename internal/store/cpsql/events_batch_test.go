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

func batchInputs(t *testing.T, tenant string, ids ...string) []EventInput {
	t.Helper()
	inputs := make([]EventInput, len(ids))
	for i, id := range ids {
		e := inboxInput(t, tenant, id, t0)
		e.Type = "probe.observation"
		inputs[i] = EventInput{Envelope: e, Options: EventAdmission{RoutingVersion: eventing.UnmatchedVersion}}
	}
	return inputs
}

func TestBatchIgnoresOnlyActiveClaims(t *testing.T) {
	runStoreContract(t, true, func(t *testing.T, s *Store) {
		ctx, tn := t.Context(), tenant()
		batch := batchInputs(t, tn, "b", "a", "a", "c")
		items, err := s.AdmitEvents(ctx, batch, t0)
		if err != nil || len(items) != 4 || !items[1].Created || items[2].Created || items[1].Record.InboxID != items[2].Record.InboxID {
			t.Fatal(items, err)
		}
		claims, err := s.ClaimEvents(ctx, "observer", time.Minute, 0, 64)
		if err != nil || len(claims) != 3 || claims[0].Envelope.ID != "b" || claims[1].Envelope.ID != "a" {
			t.Fatalf("claim order changed or duplicate: %+v %v", claims, err)
		}
		decisions := make([]eventing.Decision, len(claims))
		for i, claim := range claims {
			decisions[i] = eventing.Decision{InboxID: claim.InboxID, TenantID: tn, At: t0, Decision: "no_rule", Basis: "none"}
		}
		for _, breakClaim := range []func(*eventing.Record){
			func(r *eventing.Record) { r.LeaseEpoch++ },
			func(r *eventing.Record) { r.RoutingVersion = "new-policy" },
			func(r *eventing.Record) { r.CanonicalDigest = "other" },
			func(r *eventing.Record) { r.State = eventing.StateFailed },
		} {
			stale := slices.Clone(claims)
			breakClaim(&stale[len(stale)-1])
			if ok, err := s.CompleteIgnored(ctx, stale, decisions); ok || err == nil {
				t.Fatalf("stale batch committed: %v %v", ok, err)
			}
			for _, c := range claims {
				if _, ok, err := s.GetDecision(ctx, tn, c.InboxID); ok || err != nil {
					t.Fatalf("decision leaked: %t %v", ok, err)
				}
				if r, err := s.GetEvent(ctx, tn, c.InboxID); err != nil || r.State != eventing.StateNew || r.Attempts != 0 {
					t.Fatal(r, err)
				}
			}
		}
		if s.d == SQLite {
			if _, err := s.db.ExecContext(ctx, "CREATE TRIGGER drop_receipt BEFORE INSERT ON event_correlation_decisions BEGIN SELECT RAISE(IGNORE); END"); err != nil {
				t.Fatal(err)
			}
			if ok, err := s.CompleteIgnored(ctx, claims, decisions); ok || err == nil {
				t.Fatalf("missing decision committed: %v %v", ok, err)
			}
			if _, err := s.db.ExecContext(ctx, "DROP TRIGGER drop_receipt"); err != nil {
				t.Fatal(err)
			}
		}
		if ok, err := s.CompleteIgnored(ctx, claims, decisions); !ok || err != nil {
			t.Fatal(ok, err)
		}
		if a, err := s.AuditInbox(ctx, "", 10); err != nil || a.Completed != 3 || a.MissingDecision != 0 {
			t.Fatalf("audit: %+v %v", a, err)
		}
	})
}

func TestInboxConflictCannotReleaseOwnLease(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		ctx, tn := t.Context(), tenant()
		e := inboxInput(t, tn, "one", t0)
		opts := EventAdmission{Owner: "worker-a"}
		item, _, err := s.AdmitEvent(ctx, e, t0, opts)
		if err != nil {
			t.Fatal(err)
		}
		e.SubjectRef = "service://lab/changed"
		if _, _, err := s.AdmitEvent(ctx, e, t0, opts); !errors.Is(err, eventing.ErrConflict) {
			t.Fatal(err)
		}
		got, err := s.GetEvent(ctx, tn, item.InboxID)
		if err != nil || got.LeaseOwner != "worker-a" || got.LeaseEpoch != 1 {
			t.Fatalf("rejected redelivery released claim: %+v %v", got, err)
		}
	})
}

func TestBatchQuotaAndConcurrentRedelivery(t *testing.T) {
	runStoreContract(t, true, func(t *testing.T, s *Store) {
		ctx, tn := t.Context(), tenant()
		batch := batchInputs(t, tn, "one", "one", "two", "three")
		for i := range batch {
			batch[i].Options.Tenant.MaxPending = 3
			batch[i].Options.Source.MaxPending = 2
		}
		if r, err := s.AdmitEvents(ctx, batch, t0); r != nil || !errors.Is(err, eventing.ErrOverloaded) {
			t.Fatalf("rejected batch: %v %v", r, err)
		}
		if _, err := s.GetEventByKey(ctx, tn, "am", "one"); !errors.Is(err, work.ErrNotFound) {
			t.Fatal(err)
		}
		for i := range batch {
			batch[i].Options.Source.MaxPending = 3
		}
		var group sync.WaitGroup
		results := make(chan []eventing.Admission, 8)
		for i := range 8 {
			group.Go(func() {
				input := slices.Clone(batch)
				if i%2 == 1 {
					slices.Reverse(input)
				}
				items, err := s.AdmitEvents(ctx, input, t0)
				if err != nil {
					t.Error(err)
					return
				}
				results <- items
			})
		}
		group.Wait()
		close(results)
		ids := map[string]string{}
		fresh, total := 0, 0
		for items := range results {
			for _, item := range items {
				if item.Err != nil {
					t.Fatal(item.Err)
				}
				if item.Created {
					fresh++
				}
				total++
				id := item.Record.Envelope.ID
				if prior := ids[id]; prior != "" && item.Record.InboxID != prior {
					t.Fatal("inconsistent inbox id")
				}
				ids[id] = item.Record.InboxID
			}
		}
		if fresh != 3 || total != 32 || len(ids) != 3 {
			t.Fatalf("new=%d total=%d ids=%v", fresh, total, ids)
		}
		query := s.q("SELECT count(*),sum(events) FROM event_intake_windows WHERE tenant_id=?")
		var windows, charged int
		if err := s.db.QueryRowContext(ctx, query, tn).Scan(&windows, &charged); err != nil || windows != 2 || charged != 6 {
			t.Fatalf("windows=%d charged=%d err=%v", windows, charged, err)
		}
		wrong := slices.Clone(batch)
		wrong[3].Envelope.TenantID = tenant()
		if _, err := s.AdmitEvents(ctx, wrong, t0); !errors.Is(err, eventing.ErrInvalid) {
			t.Fatal(err)
		}
		for _, r := range []int{0, 65} {
			if _, err := s.AdmitEvents(ctx, make([]EventInput, r), t0); !errors.Is(err, eventing.ErrInvalid) {
				t.Fatalf("%d events allowed", r)
			}
		}
		changed := slices.Clone(batch)
		changed[0].Envelope.SubjectRef = fmt.Sprintf("service://%s/changed", tn)
		items, err := s.AdmitEvents(ctx, changed, t0)
		if err != nil || !errors.Is(items[0].Err, eventing.ErrConflict) || items[0].Record.InboxID != "" || items[1].Err != nil || items[1].Record.InboxID != ids["one"] {
			t.Fatal(err, items)
		}
	})
}
