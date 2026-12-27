package cpsql

import (
	"crypto/sha256"
	"database/sql"
	"fmt"
	"strings"
	"testing"
)

func TestBaselineMatchesUpgrade(t *testing.T) {
	base, err := OpenSQLite(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()
	// Normalized schema of the published 0051 SQLite baseline.
	const expected = "05f020a94a2beecca15d2bd7b2760f868683c1a4272f1766361687f9c7dbb91b"
	var definitions string
	if err = base.DB().QueryRow("SELECT group_concat(sql,';') FROM (SELECT sql FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%' AND name!='cp_schema_migrations' ORDER BY name)").Scan(&definitions); err != nil {
		t.Fatal(err)
	}
	actual := fmt.Sprintf("%x", sha256.Sum256([]byte(strings.Join(strings.Fields(definitions), " "))))
	if actual != expected {
		t.Fatalf("SQLite baseline drift: got %s, want %s", actual, expected)
	}
	if _, err := base.DB().Exec("INSERT INTO cp_schema_migrations VALUES('9999_future',1)"); err != nil {
		t.Fatal(err)
	}
	if err := base.migrateSQLite(t.Context()); err == nil {
		t.Fatal("unknown schema accepted")
	}
}

func TestSnapshotRefusesGapsInMigrationHistory(t *testing.T) {
	path := t.TempDir() + "/control.db"
	s, err := OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.DB().Exec("DELETE FROM cp_schema_migrations WHERE version='0022_world_state'"); err != nil {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	if err = ValidateSQLiteSnapshot(t.Context(), path); err == nil {
		t.Fatal("accepted incomplete migration history")
	}
}

func TestUpgradePopulatedPartialLedger(t *testing.T) {
	path := t.TempDir() + "/control #1.db"
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.Exec("CREATE TABLE cp_schema_migrations(version TEXT PRIMARY KEY,applied_at INTEGER NOT NULL)"); err != nil {
		t.Fatal(err)
	}
	migrations, err := sqliteMigrations()
	if err != nil {
		t.Fatal(err)
	}
	for _, migration := range migrations {
		if migration.version > "0047_gpu_placement" {
			break
		}
		if _, err = db.Exec(migration.body); err != nil {
			t.Fatal(err)
		}
		if _, err = db.Exec("INSERT INTO cp_schema_migrations VALUES(?,1)", migration.version); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = db.Exec("INSERT INTO shared_capacity VALUES('target',42)"); err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	upgraded, err := OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	defer upgraded.Close()
	var value, n int
	if err = upgraded.DB().QueryRow("SELECT verified_at,(SELECT count(*) FROM cp_schema_migrations) FROM shared_capacity WHERE device_key='target'").Scan(&value, &n); err != nil || n != len(migrations) || value != 42 {
		t.Fatal(value, n, err)
	}
}
