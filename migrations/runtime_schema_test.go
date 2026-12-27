package migrations

import (
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func execSQL(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(t.Context(), sql, args...); err != nil {
		t.Fatal(err)
	}
}

// Reconstruct only the differences between the supported layouts and the baseline.
func previousDatabase(t *testing.T, count int) *pgxpool.Pool {
	t.Helper()
	pool := freshDB(t)
	body, err := Source("0053_baseline")
	if err != nil {
		t.Fatal(err)
	}
	execSQL(t, pool, string(body))
	history, err := os.ReadFile("testdata/history.txt")
	if err != nil {
		t.Fatal(err)
	}
	versions := strings.Fields(string(history))[:count]
	execSQL(t, pool, `
 CREATE TABLE schema_migrations(version text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now());
 ALTER TABLE memory_outcomes NO FORCE ROW LEVEL SECURITY;
 CREATE FUNCTION set_legacy_reservation_generation() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;
 CREATE TRIGGER legacy_reservation_generation BEFORE INSERT ON admission_reservations FOR EACH ROW EXECUTE FUNCTION set_legacy_reservation_generation();
 CREATE FUNCTION restrict_compensation_work_claim() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;
 CREATE TRIGGER compensation_work_claim BEFORE UPDATE ON agent_works FOR EACH ROW EXECUTE FUNCTION restrict_compensation_work_claim();
 CREATE SCHEMA harness_compat_0041;
 CREATE VIEW harness_compat_0041.schema_migrations AS SELECT DISTINCT version,applied_at FROM schema_migrations WHERE version<'0042'`)
	if count == 51 {
		execSQL(t, pool, `DROP INDEX idx_memories_history,idx_experiences_history,idx_turns_history,idx_run_tenant_live`)
	}
	execSQL(t, pool, `INSERT INTO schema_migrations(version) SELECT unnest($1::text[])`, versions)
	return pool
}

func TestUpgradeRequiresOfflineAdoption(t *testing.T) {
	pool := previousDatabase(t, 52)
	ctx := t.Context()
	if _, err := Current(ctx, pool); !errors.Is(err, ErrLegacyLedger) {
		t.Fatalf("legacy read: %v", err)
	}
	if err := Apply(ctx, pool); !errors.Is(err, ErrLegacyLedger) {
		t.Fatalf("implicit conversion: %v", err)
	}
	other, err := pgx.ConnectConfig(ctx, pool.Config().ConnConfig)
	if err != nil {
		t.Fatal(err)
	}
	err = AdoptBaseline(ctx, pool)
	if closeErr := other.Close(ctx); closeErr != nil {
		t.Fatal(closeErr)
	}
	if err == nil || !strings.Contains(err.Error(), "exclusive") {
		t.Fatalf("adoption with concurrent client: %v", err)
	}
	execSQL(t, pool, `UPDATE compensation_scheduler_gate SET retirement_approved=TRUE`)
	for range 2 {
		if err := AdoptBaseline(ctx, pool); err != nil {
			t.Fatal(err)
		}
	}
	var ok bool
	if err := pool.QueryRow(ctx, `SELECT retirement_approved AND to_regnamespace('harness_compat_0041') IS NULL FROM compensation_scheduler_gate`).Scan(&ok); err != nil || !ok {
		t.Fatalf("gate or view cleanup: %v", err)
	}
}

func TestUpgradeRejectsDriftAtomically(t *testing.T) {
	pool := previousDatabase(t, 51)
	for _, tc := range []struct{ change, restore string }{
		{"UPDATE schema_migrations SET version='0030_unknown' WHERE version='0030_work_graph'", "UPDATE schema_migrations SET version='0030_work_graph' WHERE version='0030_unknown'"},
		{"CREATE TABLE harness_compat_0041.unrelated (id int)", "DROP TABLE harness_compat_0041.unrelated"},
		{"ALTER TABLE agent_works DISABLE ROW LEVEL SECURITY", "ALTER TABLE agent_works ENABLE ROW LEVEL SECURITY"},
		{"ALTER TABLE agent_runs ALTER COLUMN status DROP NOT NULL", "ALTER TABLE agent_runs ALTER COLUMN status SET NOT NULL"},
		{"ALTER TABLE work_actions DISABLE TRIGGER action_compensation_binding", "ALTER TABLE work_actions ENABLE TRIGGER action_compensation_binding"},
		{"GRANT EXECUTE ON FUNCTION approve_compensation_scheduler_retirement() TO PUBLIC", "REVOKE EXECUTE ON FUNCTION approve_compensation_scheduler_retirement() FROM PUBLIC"},
	} {
		execSQL(t, pool, tc.change)
		if err := AdoptBaseline(t.Context(), pool); err == nil {
			t.Fatalf("accepted drift from %s", tc.change)
		}
		var intact bool
		if err := pool.QueryRow(t.Context(), `SELECT count(*)=51 AND to_regclass('harness_compat_0041.schema_migrations') IS NOT NULL AND to_regclass('idx_memories_history') IS NULL FROM schema_migrations`).Scan(&intact); err != nil || !intact {
			t.Fatalf("failed adoption left changes: %v", err)
		}
		execSQL(t, pool, tc.restore)
	}
	if err := AdoptBaseline(t.Context(), pool); err != nil {
		t.Fatal(err)
	}
}

func TestRefuseInconsistentMigrationLedger(t *testing.T) {
	pool := freshDB(t)
	ctx := t.Context()
	if err := Apply(ctx, pool); err != nil {
		t.Fatal(err)
	}
	execSQL(t, pool, `CREATE TABLE saved_ledger AS SELECT * FROM schema_migrations`)
	for _, change := range []string{
		"DELETE FROM schema_migrations WHERE version='0053_baseline'",
		"INSERT INTO schema_migrations(version,checksum) VALUES ('9999_unknown','unknown')",
		"UPDATE schema_migrations SET checksum='unknown' WHERE version='0053_baseline'",
	} {
		execSQL(t, pool, change)
		if _, err := Current(ctx, pool); err == nil {
			t.Fatal("invalid runtime ledger accepted")
		}
		if err := Apply(ctx, pool); err == nil {
			t.Fatalf("accepted invalid ledger: %s", change)
		}
		execSQL(t, pool, "DELETE FROM schema_migrations; INSERT INTO schema_migrations SELECT * FROM saved_ledger")
	}
	if err := Apply(ctx, pool); err != nil {
		t.Fatal(err)
	}
}
