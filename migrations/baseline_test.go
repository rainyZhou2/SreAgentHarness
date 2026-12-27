package migrations

import (
	"testing"
)

func TestTeamBaseline(t *testing.T) {
	versions := Versions()
	if len(versions) == 0 || versions[0] != "0053_baseline" {
		t.Fatalf("expected a single bootstrap followed by incremental migrations, got %d files", len(versions))
	}
}

func TestBaselineExcludesLegacyWriters(t *testing.T) {
	pool := freshDB(t)
	ctx := t.Context()
	if err := Apply(ctx, pool); err != nil {
		t.Fatal(err)
	}
	var schemas, triggers, gates int
	if err := pool.QueryRow(ctx, `SELECT
 (SELECT count(*) FROM pg_namespace WHERE nspname LIKE 'harness_compat_%'),
 (SELECT count(*) FROM pg_trigger WHERE tgname IN ('legacy_reservation_generation','compensation_work_claim')),
 (SELECT count(*) FROM compensation_scheduler_gate WHERE id AND NOT retirement_approved)`).Scan(&schemas, &triggers, &gates); err != nil {
		t.Fatal(err)
	}
	if schemas != 0 || triggers != 0 || gates != 1 {
		t.Fatalf("compatibility schemas=%d writer shims=%d retirement gates=%d", schemas, triggers, gates)
	}
}

func TestRejectShadowLedger(t *testing.T) {
	pool := freshDB(t)
	ctx := t.Context()
	if err := Apply(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `ALTER TABLE schema_migrations RENAME TO real_ledger; CREATE VIEW schema_migrations AS SELECT * FROM real_ledger`); err != nil {
		t.Fatal(err)
	}
	if _, err := Current(ctx, pool); err == nil {
		t.Fatal("runtime accepted a view in place of the ledger")
	}
	if err := Apply(ctx, pool); err == nil {
		t.Fatal("migration accepted shadow ledger")
	}
}

func TestUpgradeAppliesOnlyPendingChangesAndRetriesAtomically(t *testing.T) {
	pool := freshDB(t)
	ctx := t.Context()
	base, err := embeddedPlan()
	if err != nil {
		t.Fatal(err)
	}
	plan := append([]migration(nil), base...)
	plan = append(plan, newMigration("9900_first", []byte("CREATE TABLE first_change (id int PRIMARY KEY)")),
		newMigration("9901_second", []byte("CREATE TABLE second_change (id int PRIMARY KEY); INSERT INTO second_change SELECT id FROM prerequisite")))
	if err := migrate(ctx, pool, plan, false); err == nil {
		t.Fatal("expected failed second migration")
	}
	var ok bool
	if err := pool.QueryRow(ctx, `SELECT max(version)='9900_first' AND to_regclass('first_change') IS NOT NULL
 AND to_regclass('second_change') IS NULL FROM schema_migrations`).Scan(&ok); err != nil || !ok {
		t.Fatalf("partial DDL or ledger: %v", err)
	}
	execSQL(t, pool, "CREATE TABLE prerequisite(id int); INSERT INTO prerequisite VALUES (7)")
	for range 2 {
		if err := migrate(ctx, pool, plan, false); err != nil {
			t.Fatal(err)
		}
	}
	if err := pool.QueryRow(ctx, "SELECT count(*)=1 FROM second_change WHERE id=7").Scan(&ok); err != nil || !ok {
		t.Fatalf("missing data: %v", err)
	}
	if err := Apply(ctx, pool); err == nil {
		t.Fatal("older binary accepted future migration")
	}
}

func TestConcurrentBaselineInitialization(t *testing.T) {
	pool := freshDB(t)
	ctx := t.Context()
	const clients = 5
	results := make(chan error, clients)
	for range clients {
		go func() { results <- Apply(ctx, pool) }()
	}
	for range clients {
		if err := <-results; err != nil {
			t.Error(err)
		}
	}
	versions := Versions()
	if current, err := Current(ctx, pool); err != nil || current != versions[len(versions)-1] {
		t.Fatal(current, err)
	}
}

func TestBaselineDoesNotOverwriteUntrackedObjects(t *testing.T) {
	pool := freshDB(t)
	execSQL(t, pool, "CREATE TABLE agent_runs(id int); INSERT INTO agent_runs VALUES (1)")
	if err := Apply(t.Context(), pool); err == nil {
		t.Fatal("accepted conflicting relation")
	}
	var ok bool
	if err := pool.QueryRow(t.Context(), `SELECT count(*)=1 AND to_regclass('schema_migrations') IS NULL AND to_regclass('agent_profiles') IS NULL FROM agent_runs`).Scan(&ok); err != nil || !ok {
		t.Fatal("failed initialization was not atomic", err)
	}
}
