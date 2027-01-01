package orchestration

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/eventing"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/work"
)

func TestInboxSweepDelay(t *testing.T) {
	for _, tt := range []struct {
		workers, limit, processed int
		want                      time.Duration
	}{
		{3, 64, 0, 15 * time.Millisecond}, {3, 64, 31, 15 * time.Millisecond},
		{3, 64, 32, 5 * time.Millisecond}, {3, 64, 64, 0},
		{32, 64, 1, 25 * time.Millisecond}, {1, 64, 1, 5 * time.Millisecond},
		{32, 1, 0, 5 * time.Millisecond},
	} {
		if got := inboxSweepDelay(tt.workers, tt.limit, tt.processed); got != tt.want {
			t.Errorf("%+v: got %v", tt, got)
		}
	}
}

func TestFreshCorrelationSingleWrite(t *testing.T) {
	postgresOrchestrationStore(t, func(t *testing.T, s *cpsql.Store) {
		h := signalHarness(t)
		h.store, h.ing.Store = s, s
		ctx := t.Context()
		for _, stmt := range []string{
			`CREATE TABLE event_writes (id uuid, claimed bool)`,
			`CREATE FUNCTION observe_event_write() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN INSERT INTO event_writes VALUES(NEW.id, NEW.lease_owner IS NOT NULL); RETURN NEW; END; $$`,
			`CREATE TRIGGER observe_event AFTER UPDATE ON event_inbox FOR EACH ROW EXECUTE FUNCTION observe_event_write()`,
		} {
			if _, err := s.DB().ExecContext(ctx, stmt); err != nil {
				t.Fatal(err)
			}
		}
		items := admitSignals(t, h, "start", "start", "start")
		if n, err := h.ing.Sweep(ctx, 0, 64); err != nil || n != len(items) {
			t.Fatal(n, err)
		}
		var writes, leases int
		if err := s.DB().QueryRowContext(ctx, "SELECT count(*), count(*) FILTER (WHERE claimed) FROM event_writes").Scan(&writes, &leases); err != nil {
			t.Fatal(err)
		}
		if writes != len(items) || leases != 0 {
			t.Fatalf("fresh group produced %d updates and %d intermediate leases", writes, leases)
		}
		for _, item := range items {
			r, err := s.GetEvent(ctx, "t1", item.Record.InboxID)
			if err != nil || r.State != eventing.StateProcessed || r.LeaseOwner != "" || r.LeaseEpoch != 1 || r.Attempts != 1 {
				t.Fatalf("state=%s epoch=%d attempts=%d err=%v", r.State, r.LeaseEpoch, r.Attempts, err)
			}
		}
		assertAudit := func(want int) {
			t.Helper()
			a, err := s.AuditInbox(ctx, "", 100)
			if err != nil || a.Completed != want || a.Pending+a.Dead+a.MissingDecision+a.MissingWork+a.MissingWake != 0 {
				t.Fatal(a, err)
			}
		}
		assertAudit(3)
		items = admitSignals(t, h, "start", "start")
		r, ok, err := s.ClaimEvent(ctx, "t1", items[0].Record.InboxID, "prior")
		if err != nil || !ok {
			t.Fatal(ok, err)
		}
		if _, err = s.DB().ExecContext(ctx, "UPDATE event_inbox SET lease_until=clock_timestamp()-interval '1 second' WHERE id=$1", r.InboxID); err != nil {
			t.Fatal(err)
		}
		if n, err := h.ing.Sweep(ctx, 0, 64); err != nil || n != len(items) {
			t.Fatal(n, err)
		}
		current, err := s.GetEvent(ctx, "t1", r.InboxID)
		if err != nil || current.LeaseEpoch != r.LeaseEpoch+1 {
			t.Fatal(current.LeaseEpoch, err)
		}
		if err := s.FailEvent(ctx, r, 3, time.Second, "late"); !errors.Is(err, work.ErrLeaseLost) {
			t.Fatal(err)
		}
		assertAudit(5)
	})
}

func TestFreshCorrelationRollbackAndConcurrentClaims(t *testing.T) {
	postgresOrchestrationStore(t, func(t *testing.T, s *cpsql.Store) {
		h := signalHarness(t)
		h.store, h.ing.Store = s, s
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		items := admitSignals(t, h, "start", "start", "start", "start")
		for _, stmt := range []string{
			`CREATE FUNCTION refuse_completion() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END; $$`,
			`CREATE TRIGGER reject_one BEFORE UPDATE ON event_inbox FOR EACH ROW WHEN (OLD.external_event_id='` + items[1].Record.Envelope.ID + `') EXECUTE FUNCTION refuse_completion()`,
		} {
			if _, err := s.DB().ExecContext(ctx, stmt); err != nil {
				t.Fatal(err)
			}
		}
		if d, ok, err := s.TryCorrelateFresh(ctx, 4, h.ing.planFresh); !errors.Is(err, work.ErrLeaseLost) || ok || len(d) != 0 {
			t.Fatal(d, ok, err)
		}
		for _, table := range []string{"event_correlation_decisions", "agent_works", "work_events", "work_outbox_messages", "work_correlations"} {
			var count int
			if err := s.DB().QueryRowContext(ctx, "SELECT count(*) FROM "+table).Scan(&count); err != nil || count != 0 {
				t.Fatal(table, count, err)
			}
		}
		if _, err := s.DB().ExecContext(ctx, "DROP TRIGGER reject_one ON event_inbox"); err != nil {
			t.Fatal(err)
		}
		tx, err := s.DB().BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if _, err := tx.ExecContext(ctx, "SELECT id FROM event_inbox WHERE id=$1 FOR UPDATE", items[0].Record.InboxID); err != nil {
			t.Fatal(err)
		}
		d, ok, err := s.TryCorrelateFresh(ctx, 4, h.ing.planFresh)
		if err != nil || !ok || len(d) != 3 {
			t.Fatal(len(d), ok, err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		if n, err := h.ing.Sweep(ctx, 0, 64); n != 1 || err != nil {
			t.Fatal(n, err)
		}
		for _, item := range items {
			r, err := s.GetEvent(ctx, "t1", item.Record.InboxID)
			if err != nil || r.State != eventing.StateProcessed || r.WorkID != d[0].WorkID || r.LeaseEpoch != 1 || r.Attempts != 1 {
				t.Fatalf("event %s work %s epoch %d attempts %d: %v", r.InboxID, r.WorkID, r.LeaseEpoch, r.Attempts, err)
			}
		}
	})
}

func TestFreshCorrelationRejectsPartialCommit(t *testing.T) {
	postgresOrchestrationStore(t, func(t *testing.T, s *cpsql.Store) {
		h := signalHarness(t)
		h.store, h.ing.Store = s, s
		ctx := t.Context()
		items := admitSignals(t, h, "start", "start")
		id := items[1].Record.InboxID
		for _, injection := range []struct{ table, body string }{
			{"agent_works", `UPDATE event_inbox SET attempts=1 WHERE id='` + id + `'; RETURN NEW;`},
			{"event_correlation_decisions", `IF NEW.inbox_id='` + id + `' THEN RETURN NULL; END IF; RETURN NEW;`},
		} {
			for _, sql := range []string{
				`CREATE OR REPLACE FUNCTION inject_conflict() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ` + injection.body + ` END; $$`,
				`CREATE TRIGGER inject_conflict BEFORE INSERT ON ` + injection.table + ` FOR EACH ROW EXECUTE FUNCTION inject_conflict()`,
			} {
				if _, err := s.DB().ExecContext(ctx, sql); err != nil {
					t.Fatal(err)
				}
			}
			if d, ok, err := s.TryCorrelateFresh(ctx, 2, h.ing.planFresh); err == nil || ok || len(d) != 0 {
				t.Fatalf("%s: decisions=%d handled=%v err=%v", injection.table, len(d), ok, err)
			}
			if _, err := s.DB().ExecContext(ctx, "DROP TRIGGER inject_conflict ON "+injection.table); err != nil {
				t.Fatal(err)
			}
			for _, item := range items {
				r, err := s.GetEvent(ctx, "t1", item.Record.InboxID)
				if err != nil || r.State != eventing.StateNew || r.LeaseEpoch != 0 || r.Attempts != 0 {
					t.Fatalf("state=%s epoch=%d attempts=%d err=%v", r.State, r.LeaseEpoch, r.Attempts, err)
				}
			}
		}
		if d, ok, err := s.TryCorrelateFresh(ctx, 2, h.ing.planFresh); err != nil || !ok || len(d) != 2 || d[0].Decision != cpsql.CorrCreated {
			t.Fatal(d, ok, err)
		}
	})
}

func TestFreshCorrelationRequiresOrdinaryCreate(t *testing.T) {
	h := signalHarness(t)
	for _, kinds := range [][]string{{"start", "follow"}, {"start", "unmatched"}, {"follow", "follow"}} {
		items := admitSignals(t, h, kinds...)
		if _, ok, err := h.ing.planFresh([]eventing.Record{items[0].Record, items[1].Record}); ok || err != nil {
			t.Fatal(kinds, ok, err)
		}
	}
	items := admitSignals(t, h, "start", "start")
	for name, change := range map[string]func(*eventing.Record){
		"tenant":     func(r *eventing.Record) { r.Envelope.TenantID = "other" },
		"version":    func(r *eventing.Record) { r.RoutingVersion = "changed" },
		"payload":    func(r *eventing.Record) { r.Envelope.PayloadStored = true },
		"trigger":    func(r *eventing.Record) { r.Envelope.Trigger = true },
		"expiration": func(r *eventing.Record) { at := h.clock.Now(); r.Envelope.ExpiresAt = &at },
	} {
		records := []eventing.Record{items[0].Record, items[1].Record}
		change(&records[1])
		if _, ok, err := h.ing.planFresh(records); ok || err != nil {
			t.Fatal(name, ok, err)
		}
	}
}

func TestFreshCorrelationBoundedBacklog(t *testing.T) {
	postgresOrchestrationStore(t, func(t *testing.T, s *cpsql.Store) {
		h := signalHarness(t)
		h.store, h.ing.Store = s, s
		ctx := t.Context()
		kinds := make([]string, 64)
		for i := range kinds {
			kinds[i] = "start"
		}
		for range 4 {
			admitSignals(t, h, kinds...)
		}
		const limit = 256
		d, ok, err := s.TryCorrelateFresh(ctx, limit, h.ing.planFresh)
		if !ok || err != nil || len(d) != limit {
			t.Fatalf("decisions=%d handled=%v err=%v", len(d), ok, err)
		}
		attached, throttled := 0, 0
		for i, v := range d {
			if v.WorkID != d[0].WorkID || i == 0 && v.Decision != cpsql.CorrCreated {
				t.Fatal(i, v)
			}
			switch v.Decision {
			case cpsql.CorrAttached:
				attached++
			case cpsql.CorrThrottled:
				throttled++
			}
		}
		if attached != 120 || throttled != 135 {
			t.Fatal(attached, throttled)
		}
		a, err := s.AuditInbox(ctx, "", 500)
		if err != nil || a.Completed != limit || a.MissingDecision+a.MissingWake+a.MissingWork != 0 {
			t.Fatal(a, err)
		}
		if _, _, err := s.TryCorrelateFresh(ctx, limit+1, h.ing.planFresh); !errors.Is(err, eventing.ErrInvalid) {
			t.Fatalf("unbounded batch: %v", err)
		}
		for _, compressed := range []bool{false, true} {
			h.ing.Inbox.CompressPayloads = compressed
			inputs := make([]eventing.Envelope, 12)
			for i := range inputs {
				inputs[i] = eventing.Envelope{TenantID: "t1", Source: "probe", ID: cpkit.NewID(), Type: "signal.start", SubjectRef: "deployment://prod/checkout", Payload: []byte(`"` + strings.Repeat("p", 512<<10) + `"`)}
			}
			if _, err := h.ing.AcceptBatch(ctx, inputs); err != nil {
				t.Fatal(err)
			}
			var packed int
			if err := s.DB().QueryRowContext(ctx, "SELECT count(*) FROM event_inbox WHERE processing_state='NEW' AND payload_snappy IS NOT NULL").Scan(&packed); err != nil || compressed && packed != len(inputs) || !compressed && packed != 0 {
				t.Fatalf("compressed=%v packed=%d err=%v", compressed, packed, err)
			}
			d, ok, err = s.TryCorrelateFresh(ctx, limit, h.ing.planFresh)
			if !ok || err != nil || len(d) != 7 {
				t.Fatalf("byte bound: decisions=%d handled=%v err=%v", len(d), ok, err)
			}
			if n, err := h.ing.Sweep(ctx, 0, 64); err != nil || n != 5 {
				t.Fatal(n, err)
			}
		}
	})
}

func TestFreshCorrelationConfiguration(t *testing.T) {
	for _, tc := range []struct {
		value, want int
		invalid     bool
	}{
		{-1, 0, true}, {0, 64, false}, {1, 1, false}, {48, 48, false}, {256, 256, false}, {257, 0, true},
	} {
		p := eventing.InboxPolicy{CorrelationBatch: tc.value}
		if err := p.Validate(); (err != nil) != tc.invalid || err == nil && p.CorrelationLimit() != tc.want {
			t.Fatalf("limit=%d resolved=%d err=%v", tc.value, p.CorrelationLimit(), err)
		}
	}
}
