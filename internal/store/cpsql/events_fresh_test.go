package cpsql

import (
	"strings"
	"testing"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/eventing"
)

func TestFreshCompletionUsesInboxKeysWithStalePendingStats(t *testing.T) {
	runStoreContract(t, true, func(t *testing.T, s *Store) {
		if s.d != Postgres {
			return
		}
		ctx := t.Context()
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		const insert = `INSERT INTO event_inbox (id,tenant_id,source,external_event_id,event_type,subject_ref,envelope,occurred_at,observed_at,received_at,updated_at,processing_state)
			SELECT gen_random_uuid(),'load','probe',i,'signal','api','{}',now(),now(),now(),now(),$1 FROM generate_series($2::int,$3::int) i`
		if _, err := tx.ExecContext(ctx, insert, "PROCESSED", 1, 20000); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.ExecContext(ctx, "ANALYZE event_inbox"); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.ExecContext(ctx, insert, "NEW", 20001, 24000); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.ExecContext(ctx, "SET LOCAL enable_sort=off"); err != nil {
			t.Fatal(err)
		}
		var args []any
		for range eventing.MaxBatch {
			args = append(args, cpkit.NewID(), "digest", "attached", "{}")
		}
		args = append(args, "PROCESSED", cpkit.NewID(), t0, "load", "v1", "rule")
		var plan string
		query := s.q("EXPLAIN (FORMAT JSON, COSTS OFF) " + freshCompletionSQL(eventing.MaxBatch))
		if err := tx.QueryRowContext(ctx, query, args...).Scan(&plan); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(plan, "event_inbox_pkey") || strings.Contains(plan, "idx_event_inbox_pending") {
			t.Fatalf("completion can scan unrelated pending events under the work lock: %s", plan)
		}
	})
}
