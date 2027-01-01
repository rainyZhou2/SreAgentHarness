package cpsql

import (
	"context"
	"testing"
	"time"

	"go-sre-harness/internal/eventing"
)

func TestRetentionRespectsLimitAndSkipsBusyRows(t *testing.T) {
	runStoreContract(t, true, func(t *testing.T, s *Store) {
		ctx, tn := t.Context(), tenant()
		for i, key := range []string{"a", "b", "c", "d"} {
			at := t0.Add(time.Duration(i) * time.Minute)
			w := newWork(tn, "work-"+key)
			if _, _, err := s.Correlate(ctx, CorrelateRequest{TenantID: tn, GroupKey: key, Rule: "r", Window: time.Minute, Now: at, Create: &w, EventID: key}); err != nil {
				t.Fatal(err)
			}
			e, _, err := s.InsertEvent(ctx, inboxInput(t, tn, key, at), at)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.MarkEvent(ctx, tn, e.InboxID, eventing.StateIgnored, "", "ignored", "", 1); err != nil {
				t.Fatal(err)
			}
		}
		check := func(ctx context.Context, n int64) {
			t.Helper()
			if got, err := s.PurgeCorrelations(ctx, t0.Add(4*time.Minute), 1); err != nil || got != n {
				t.Fatalf("deleted %d groups, want %d, err=%v", got, n, err)
			}
			got, err := s.PurgeEvents(ctx, t0.Add(4*time.Minute), InboxRetention{Payload: time.Minute, Batch: 1})
			if err != nil || got.PayloadsStripped != n {
				t.Fatalf("stripped %+v want %d err=%v", got, n, err)
			}
		}
		if s.d == Postgres {
			tx, err := s.db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			for _, q := range []string{"SELECT 1 FROM work_correlations WHERE group_key='a' FOR UPDATE", "SELECT 1 FROM event_inbox WHERE external_event_id='a' FOR UPDATE"} {
				if _, err := tx.ExecContext(ctx, q); err != nil {
					t.Fatal(err)
				}
			}
			op, stop := context.WithTimeout(ctx, 2*time.Second)
			defer stop()
			check(op, 1)
			a, err := s.GetEventByKey(op, tn, "am", "a")
			if err != nil || len(a.Envelope.Payload) == 0 {
				t.Fatal("locked event changed", err)
			}
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
		} else {
			check(ctx, 1)
		}
		check(ctx, 1)
		check(ctx, 1)
		check(ctx, 0)
	})
}
