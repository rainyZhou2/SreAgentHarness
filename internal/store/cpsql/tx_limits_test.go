package cpsql

import (
	"database/sql"
	"testing"
	"time"
)

func TestPostgresLimitsAreTransactionLocal(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		if s.d != Postgres {
			return
		}
		ctx := t.Context()
		s.db.SetMaxOpenConns(1)
		const read = `SELECT current_setting('lock_timeout'),current_setting('statement_timeout')`
		var before, inside, after [2]string
		if err := s.db.QueryRowContext(ctx, read).Scan(&before[0], &before[1]); err != nil {
			t.Fatal(err)
		}
		s.LockTimeout, s.StatementTimeout = 315*time.Millisecond, 4500*time.Millisecond
		if err := s.tx(ctx, func(tx *sql.Tx) error {
			return tx.QueryRowContext(ctx, read).Scan(&inside[0], &inside[1])
		}); err != nil {
			t.Fatal(err)
		}
		if err := s.db.QueryRowContext(ctx, read).Scan(&after[0], &after[1]); err != nil {
			t.Fatal(err)
		}
		if before != after || inside != [2]string{"315ms", "4500ms"} {
			t.Fatalf("before=%v inside=%v after=%v", before, inside, after)
		}
	})
}
