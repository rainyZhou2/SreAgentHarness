package cpsql

import (
	"crypto/sha256"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"testing"
)

func TestBaselineMatchesUpgrade(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	plan, err := sqliteMigrations()
	if err != nil {
		t.Fatal(err)
	}
	tx, err := db.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err := applySQLitePlan(t.Context(), tx, plan[:1]); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	// Normalized schema of the published 0051 SQLite baseline.
	const expected = "05f020a94a2beecca15d2bd7b2760f868683c1a4272f1766361687f9c7dbb91b"
	var definitions string
	if err = db.QueryRow("SELECT group_concat(sql,';') FROM (SELECT sql FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%' AND name!='cp_schema_migrations' ORDER BY name)").Scan(&definitions); err != nil {
		t.Fatal(err)
	}
	actual := fmt.Sprintf("%x", sha256.Sum256([]byte(strings.Join(strings.Fields(definitions), " "))))
	if actual != expected {
		t.Fatalf("SQLite baseline drift: got %s, want %s", actual, expected)
	}
	if _, err := db.Exec(`INSERT INTO agent_works(id,tenant_id,kind,status,title,goal,goal_hash,template,template_id,template_version,
 create_idempotency_key,create_request_hash,created_at,updated_at,lease_owner,lease_until)
 VALUES('w','t','incident','ACTIVE','work','{}','hash','{}','test',1,'key','request',1,2,'old',1234)`); err != nil {
		t.Fatal(err)
	}
	base, err := OpenSharedSQLite(t.Context(), db)
	if err != nil {
		t.Fatal(err)
	}
	var preserved bool
	if err := db.QueryRow("SELECT lease_epoch=0 AND lease_owner='old' AND lease_until=1234 FROM agent_works WHERE id='w'").Scan(&preserved); err != nil || !preserved {
		t.Fatalf("upgrade changed legacy Work: %v", err)
	}
	if _, err := base.DB().Exec("INSERT INTO cp_schema_migrations VALUES('9999_future',1,'future')"); err != nil {
		t.Fatal(err)
	}
	if err := base.migrateSQLite(t.Context()); err == nil {
		t.Fatal("unknown schema accepted")
	}
}

func TestSnapshotRefusesGapsInMigrationHistory(t *testing.T) {
	for _, version := range []string{"0022_world_state", "0051_action_reviews"} {
		t.Run(version, func(t *testing.T) {
			path := t.TempDir() + "/control.db"
			db := preBaselineDB(t, path, "0051_action_reviews")
			if _, err := db.Exec("DELETE FROM cp_schema_migrations WHERE version=?", version); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			assertSQLiteRejected(t, path)
		})
	}
}

func TestUpgradePopulatedPartialLedger(t *testing.T) {
	path := t.TempDir() + "/control #1.db"
	db := preBaselineDB(t, path, "0047_gpu_placement")
	if _, err := db.Exec("INSERT INTO shared_capacity VALUES('target',42)"); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	upgraded, err := OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	defer upgraded.Close()
	var value, n int
	if err = upgraded.DB().QueryRow("SELECT verified_at,(SELECT count(*) FROM cp_schema_migrations) FROM shared_capacity WHERE device_key='target'").Scan(&value, &n); err != nil || n != 6 || value != 42 {
		t.Fatal(value, n, err)
	}
}

func preBaselineDB(t *testing.T, path, version string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	db.SetMaxOpenConns(1)
	if _, err := db.Exec("CREATE TABLE cp_schema_migrations(version TEXT PRIMARY KEY,applied_at INTEGER NOT NULL)"); err != nil {
		t.Fatal(err)
	}
	source, err := os.ReadFile("testdata/prebaseline.sql")
	if err != nil {
		t.Fatal(err)
	}
	for _, block := range strings.Split(strings.ReplaceAll(string(source), "\r\n", "\n"), "-- migration ")[1:] {
		name, body, _ := strings.Cut(block, "\n")
		if _, err := db.Exec(body); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec("INSERT INTO cp_schema_migrations VALUES(?,1)", name); err != nil {
			t.Fatal(err)
		}
		if version == name {
			return db
		}
	}
	t.Fatalf("missing historical version %s", version)
	return nil
}

func TestEverySQLiteUpgradePrefix(t *testing.T) {
	versions := preBaselineSQLite()
	if len(versions) != 23 {
		t.Fatal("incomplete historical catalog")
	}
	for _, v := range versions {
		t.Run(v.version, func(t *testing.T) {
			db := preBaselineDB(t, ":memory:", v.version)
			if _, err := db.Exec(`CREATE TABLE kernel_only (id INTEGER); INSERT INTO kernel_only VALUES (123);
INSERT INTO agent_works(id,tenant_id,kind,status,title,goal,goal_hash,template,template_id,template_version,
 create_idempotency_key,create_request_hash,created_at,updated_at)
 VALUES('w','t','incident','CANCELLED','work','{}','hash','{}','test',1,'key','request',1,2)`); err != nil {
				t.Fatal(err)
			}
			store, err := OpenSharedSQLite(t.Context(), db)
			if err != nil {
				t.Fatal(err)
			}
			if err := store.migrateSQLite(t.Context()); err != nil {
				t.Fatal(err)
			}
			queue := "routine-work"
			if v.version < "0027" {
				queue = "incident-investigate"
			}
			var ok bool
			err = db.QueryRow(`SELECT k.id=123 AND w.status='CANCELLED' AND
 (SELECT count(*) FROM work_goals WHERE goal_hash='hash')=? AND
 (SELECT count(*) FROM work_revocations WHERE work_id='w')=? AND
 w.queue=? AND w.lease_epoch=0 AND (SELECT count(*) FROM cp_schema_migrations)=6 AND EXISTS (SELECT 1 FROM sqlite_schema WHERE name='idx_work_event_window')
 FROM agent_works AS w, kernel_only AS k WHERE w.id='w'`,
				v.version < "0025", v.version < "0039", queue).Scan(&ok)
			if err != nil || !ok {
				t.Fatalf("unexpected data after upgrade: %v", err)
			}
		})
	}
}

func TestSQLiteUpgradeRollback(t *testing.T) {
	path := t.TempDir() + "/control.db"
	db := preBaselineDB(t, path, "0038_event_recovery")
	if _, err := db.Exec(`INSERT INTO agent_works(id,tenant_id,kind,status,title,goal,goal_hash,template,template_id,template_version,
 create_idempotency_key,create_request_hash,created_at,updated_at)
 VALUES('w','t','incident','ACTIVE','work','{}','hash','{}','test',1,'key','request',1,2);
 INSERT INTO work_events(tenant_id,work_id,event_seq,event_id,type,actor_type,payload,occurred_at)
 VALUES('t','w',1,'id','work.status_changed','system','{',2)`); err != nil {
		t.Fatal(err)
	}
	if err := ValidateSQLiteSnapshot(t.Context(), path); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenSharedSQLite(t.Context(), db); err == nil || !strings.Contains(err.Error(), "backfill SQLite 0039") {
		t.Fatalf("expected backfill failure: %v", err)
	}
	if err := ValidateSQLiteSnapshot(t.Context(), path); err != nil {
		t.Fatal("partial migration committed", err)
	}
	var payload string
	if err := db.QueryRow("SELECT payload FROM work_events").Scan(&payload); err != nil || payload != "{" {
		t.Fatal(payload, err)
	}
	if _, err := db.Exec("UPDATE work_events SET payload='{}'"); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenSharedSQLite(t.Context(), db); err != nil {
		t.Fatal(err)
	}
}
