package cpsql

import (
	"crypto/sha256"
	"database/sql"
	"fmt"
	"slices"
	"strings"
	"testing"
)

func TestSQLiteCorrelationWindowIndex(t *testing.T) {
	store, err := OpenSQLite(t.TempDir() + "/control.db")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	for _, kind := range []string{"work.event_attached", "work.events_throttled"} {
		var id, parent, unused int
		var plan string
		err := store.DB().QueryRowContext(t.Context(), `EXPLAIN QUERY PLAN SELECT 1 FROM work_events
			WHERE tenant_id=? AND work_id=? AND type='`+kind+`' AND occurred_at>=? LIMIT ?`,
			"t", "w", 1, 120).Scan(&id, &parent, &unused, &plan)
		if err != nil || !strings.Contains(plan, "idx_work_event_window") {
			t.Fatalf("%s: plan %s, err %v", kind, plan, err)
		}
	}
}

func TestSQLiteFreshLedgerAndReopen(t *testing.T) {
	path := t.TempDir() + "/control #1.db"
	store, err := OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	var count int
	if err := store.DB().QueryRow("SELECT count(*) FROM cp_schema_migrations").Scan(&count); err != nil || count != 6 {
		t.Fatalf("fresh migration count = %d, want 6: %v", count, err)
	}
	var version, checksum string
	var applied int64
	if err := store.DB().QueryRow("SELECT version, checksum, applied_at FROM cp_schema_migrations WHERE version='0053_baseline'").Scan(&version, &checksum, &applied); err != nil {
		t.Fatal(err)
	}
	const pinned = "aeb611ffea1ba252e8bc4b3ecd895612dffedc37c9095c4587dc6f98b6e9f89b"
	source := strings.ReplaceAll(sqliteSchema, "\r\n", "\n")
	if version != "0053_baseline" || checksum != pinned || checksum != fmt.Sprintf("%x", sha256.Sum256([]byte(source))) || applied <= 0 {
		t.Fatalf("invalid ledger entry %q %q %d", version, checksum, applied)
	}
	if _, err := store.DB().Exec("INSERT INTO shared_capacity VALUES ('kept',42)"); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if err := ValidateSQLiteSnapshot(t.Context(), path); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	var ok bool
	if err := reopened.DB().QueryRow(`SELECT applied_at=? AND checksum=? AND verified_at=42
 FROM cp_schema_migrations,shared_capacity WHERE version='0053_baseline' AND device_key='kept'`, applied, checksum).Scan(&ok); err != nil || !ok {
		t.Fatalf("ledger or data changed on reopen: %v", err)
	}
}

func TestSQLiteRejectsDamagedSchema(t *testing.T) {
	for name, damage := range map[string]string{
		"bad checksum":    "UPDATE cp_schema_migrations SET checksum=lower(hex(zeroblob(32)))",
		"deleted version": "UPDATE cp_schema_migrations SET version='0054_unknown' WHERE version='0053_baseline'",
		"missing epoch":   "ALTER TABLE agent_works DROP COLUMN lease_epoch",
		"wrong ledger":    "ALTER TABLE cp_schema_migrations DROP COLUMN checksum",
		"missing index":   "DROP INDEX idx_work_actions_recovery",
		"changed trigger": "DROP TRIGGER event_inbox_coverage_insert; CREATE TRIGGER event_inbox_coverage_insert AFTER INSERT ON event_inbox BEGIN SELECT 1; END",
		"ledger trigger":  "CREATE TRIGGER disable_ledger BEFORE INSERT ON cp_schema_migrations BEGIN SELECT RAISE(IGNORE); END",
		"empty ledger":    "DELETE FROM cp_schema_migrations",
		"missing ledger":  "DROP TABLE cp_schema_migrations",
		"view ledger":     "ALTER TABLE cp_schema_migrations RENAME TO misplaced; CREATE VIEW cp_schema_migrations AS SELECT * FROM misplaced",
	} {
		t.Run(name, func(t *testing.T) {
			path := t.TempDir() + "/control.db"
			store, err := OpenSQLite(path)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := store.DB().Exec(damage); err != nil {
				t.Fatal(err)
			}
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			assertSQLiteRejected(t, path)
		})
	}
}

func assertSQLiteRejected(t *testing.T, path string) {
	t.Helper()
	if err := ValidateSQLiteSnapshot(t.Context(), path); err == nil {
		t.Error("accepted damaged SQLite snapshot")
	}
	if s, err := OpenSQLite(path); err == nil {
		s.Close()
		t.Error("opened damaged SQLite database")
	}
	dst, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer dst.Close()
	dst.SetMaxOpenConns(1)
	if err := ImportSQLite(t.Context(), dst, path); err == nil {
		t.Error("imported damaged SQLite database")
	}
	var n int
	if err := dst.QueryRow("SELECT count(*) FROM sqlite_schema").Scan(&n); err != nil || n != 0 {
		t.Fatalf("failed import changed destination: %d objects, %v", n, err)
	}
}

func TestSQLiteFutureMigration(t *testing.T) {
	store, err := OpenSQLite(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	next := sqliteVersion{version: "0065_history", body: `CREATE TABLE cp_history (id TEXT PRIMARY KEY);
INSERT INTO shared_capacity VALUES ('target', 2);`}
	current, err := sqliteMigrations()
	if err != nil {
		t.Fatal(err)
	}
	plan, err := buildSQLitePlan(t.Context(), append(slices.Clone(current), next))
	if err != nil {
		t.Fatal(err)
	}
	apply := func(tx *sql.Tx) error {
		return applySQLitePlan(t.Context(), tx, plan)
	}
	if _, err := store.DB().Exec("INSERT INTO shared_capacity VALUES ('target', 1)"); err != nil {
		t.Fatal(err)
	}
	if err := store.tx(t.Context(), apply); err == nil {
		t.Fatal("migration committed a conflicting insert")
	}
	if err := store.migrateSQLite(t.Context()); err != nil {
		t.Fatal("failed migration changed the ledger", err)
	}
	if _, err := store.DB().Exec("DELETE FROM shared_capacity WHERE device_key='target'"); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := store.tx(t.Context(), apply); err != nil {
			t.Fatal(err)
		}
	}
	var ok bool
	if err := store.DB().QueryRow("SELECT checksum=? AND (SELECT count(*) FROM cp_schema_migrations)=? FROM cp_schema_migrations WHERE version=?", next.checksum(), len(plan), next.version).Scan(&ok); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if err := store.migrateSQLite(t.Context()); err == nil {
		t.Fatal("older build accepted future version")
	}
	if _, err := store.DB().Exec("DROP TABLE cp_history"); err != nil {
		t.Fatal(err)
	}
	if err := store.tx(t.Context(), apply); err == nil {
		t.Fatal("missing future table accepted")
	}
}

func TestSQLiteImportPreservesUpgradedHistory(t *testing.T) {
	path := t.TempDir() + "/old #1.db"
	db := preBaselineDB(t, path, "0047_gpu_placement")
	if _, err := db.Exec("INSERT INTO shared_capacity VALUES ('target',42)"); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := ValidateSQLiteSnapshot(t.Context(), path); err != nil {
		t.Fatal(err)
	}
	dst, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer dst.Close()
	dst.SetMaxOpenConns(1)
	if err := ImportSQLite(t.Context(), dst, path); err == nil {
		t.Fatal("imported unupgraded source")
	}
	src, err := OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	var applied int64
	if err := src.DB().QueryRow("SELECT applied_at FROM cp_schema_migrations WHERE version='0055_work_lease_epoch'").Scan(&applied); err != nil {
		t.Fatal(err)
	}
	if err := src.Close(); err != nil {
		t.Fatal(err)
	}
	if err := ImportSQLite(t.Context(), dst, path); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenSharedSQLite(t.Context(), dst); err != nil {
		t.Fatal(err)
	}
	var ok bool
	if err := dst.QueryRow(`SELECT applied_at=? AND verified_at=42 FROM cp_schema_migrations, shared_capacity WHERE version='0055_work_lease_epoch' AND device_key='target'`, applied).Scan(&ok); err != nil || !ok {
		t.Fatal(ok, err)
	}
}
