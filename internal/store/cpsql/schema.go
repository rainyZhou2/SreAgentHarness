package cpsql

import (
	"context"
	"crypto/sha256"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"

	"go-sre-harness/internal/localdb"
)

//go:embed schema.sql
var sqliteSchema string

//go:embed events_schema.sql
var sqliteInboxClaims string

const createSQLiteLedger = `CREATE TABLE cp_schema_migrations (
 version TEXT NOT NULL PRIMARY KEY, applied_at INTEGER NOT NULL, checksum TEXT NOT NULL
)`

type sqliteVersion struct {
	version, body, catalog string
	objects                []sqliteObject
}

func (v sqliteVersion) checksum() string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(v.body)))
}

type sqliteObject struct {
	kind, name, ddl string
}

// Build the catalog from trusted DDL once. A shared database also contains
// kernel tables, which have their own version and upgrade path.
var sqliteMigrations = sync.OnceValues(func() ([]sqliteVersion, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return buildSQLitePlan(ctx, []sqliteVersion{
		{version: "0053_baseline", body: sqliteSchema},
		{version: "0055_work_lease_epoch", body: `ALTER TABLE agent_works ADD COLUMN lease_epoch INTEGER NOT NULL DEFAULT 0
 CHECK (typeof(lease_epoch) = 'integer' AND lease_epoch >= 0);`},
		{version: "0056_inbox_claims", body: sqliteInboxClaims},
		{version: "0057_inventory", body: sqliteInventorySchema},
		{version: "0061_inventory_handoff", body: sqliteInventoryHandoff},
		{version: "0064_correlation_window", body: `CREATE INDEX idx_work_event_window
 ON work_events (tenant_id, work_id, type, occurred_at)
 WHERE type='work.event_attached' OR type='work.events_throttled';`},
	})
})

func buildSQLitePlan(ctx context.Context, plan []sqliteVersion) ([]sqliteVersion, error) {
	if len(plan) == 0 || plan[0].version != "0053_baseline" {
		return nil, errors.New("invalid SQLite baseline")
	}
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		return nil, err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	valid := regexp.MustCompile(`^[0-9]{4}_[a-z][a-z0-9_]*$`)
	for i := range plan {
		v := &plan[i]
		if !valid.MatchString(v.version) || (i > 0 && v.version[:4] <= plan[i-1].version[:4]) || strings.TrimSpace(v.body) == "" {
			return nil, fmt.Errorf("invalid SQLite migration %q", v.version)
		}
		v.body = strings.ReplaceAll(v.body, "\r\n", "\n")
		if _, err := db.ExecContext(ctx, v.body); err != nil {
			return nil, fmt.Errorf("build SQLite catalog %s: %w", v.version, err)
		}
		v.objects, err = sqliteObjects(ctx, db)
		if err != nil {
			return nil, err
		}
		var definitions string
		if err := db.QueryRowContext(ctx, `SELECT group_concat(sql,';') FROM
 (SELECT sql FROM sqlite_schema WHERE name NOT GLOB 'sqlite_*' ORDER BY name)`).Scan(&definitions); err != nil {
			return nil, err
		}
		v.catalog = sqliteCatalogDigest(definitions)
	}
	return plan, nil
}

func sqliteObjects(ctx context.Context, db *sql.DB) ([]sqliteObject, error) {
	rows, err := db.QueryContext(ctx, "SELECT type,name,sql FROM sqlite_schema WHERE name NOT GLOB 'sqlite_*' ORDER BY rowid")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var objects []sqliteObject
	for rows.Next() {
		var obj sqliteObject
		if err := rows.Scan(&obj.kind, &obj.name, &obj.ddl); err != nil {
			return nil, err
		}
		objects = append(objects, obj)
	}
	return objects, rows.Err()
}

func sqliteCatalogDigest(definitions string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(strings.Join(strings.Fields(definitions), " "))))
}

func (v sqliteVersion) verify(ctx context.Context, tx *sql.Tx, schema string) error {
	var names []string
	for _, o := range v.objects {
		if o.kind == "table" || o.kind == "view" {
			names = append(names, o.name)
		}
	}
	var definitions string
	err := tx.QueryRowContext(ctx, `SELECT coalesce(group_concat(sql,';'),'') FROM
 (SELECT sql FROM `+schema+`.sqlite_schema WHERE tbl_name IN (`+placeholders(len(names))+`)
 AND name NOT GLOB 'sqlite_*' ORDER BY name)`, anys(names)...).Scan(&definitions)
	if err != nil {
		return err
	}
	if sqliteCatalogDigest(definitions) != v.catalog {
		return fmt.Errorf("control plane catalog does not match SQLite migration %s", v.version)
	}
	return nil
}

func (v sqliteVersion) record(ctx context.Context, tx *sql.Tx) error {
	if err := v.verify(ctx, tx, "main"); err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `INSERT INTO main.cp_schema_migrations (version, applied_at, checksum) VALUES(?,?,?)`,
		v.version, time.Now().UnixMicro(), v.checksum())
	if err != nil {
		return fmt.Errorf("record SQLite migration %s: %w", v.version, err)
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return fmt.Errorf("SQLite ledger rejected migration %s", v.version)
	}
	return nil
}

type sqliteHistory struct {
	applied int
	legacy  string
}

func inspectSQLite(ctx context.Context, tx *sql.Tx, schema string, plan []sqliteVersion) (sqliteHistory, error) {
	var history sqliteHistory
	var ddl string
	var n int
	err := tx.QueryRowContext(ctx, `SELECT coalesce(max(CASE WHEN type='table' THEN sql END),''),count(*)
 FROM `+schema+`.sqlite_schema WHERE tbl_name='cp_schema_migrations' COLLATE NOCASE AND sql IS NOT NULL`).Scan(&ddl, &n)
	if err != nil || n == 0 {
		return history, err
	}
	if n != 1 {
		return history, errors.New("unexpected objects on SQLite migration ledger")
	}
	compact := func(s string) string { return strings.Join(strings.Fields(s), "") }
	legacy := false
	base := plan[0]
	checksum := "checksum"
	switch compact(ddl) {
	case compact(createSQLiteLedger):
	case compact("CREATE TABLE cp_schema_migrations(version TEXT PRIMARY KEY, applied_at INTEGER NOT NULL)"):
		legacy = true
		plan = preBaselineSQLite()
		checksum = "''"
	default:
		return history, errors.New("invalid SQLite migration ledger")
	}
	rows, err := tx.QueryContext(ctx, "SELECT version,"+checksum+",applied_at FROM "+schema+".cp_schema_migrations ORDER BY version COLLATE BINARY LIMIT ?", len(plan)+1)
	if err != nil {
		return history, err
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var version, sum string
		var at int64
		if err := rows.Scan(&version, &sum, &at); err != nil {
			return history, err
		}
		if count >= len(plan) || version != plan[count].version || at <= 0 {
			return history, errors.New("invalid or unsupported SQLite migration history")
		}
		if !legacy && sum != plan[count].checksum() {
			return history, fmt.Errorf("SQLite migration checksum mismatch for %s", version)
		}
		count++
	}
	if err := rows.Err(); err != nil {
		return history, err
	}
	if count == 0 {
		return history, errors.New("empty SQLite migration history")
	}
	last := plan[count-1]
	if legacy {
		last.objects = base.objects
		history.legacy = last.version
	} else {
		history.applied = count
	}
	return history, last.verify(ctx, tx, schema)
}

func applySQLiteSchema(ctx context.Context, tx *sql.Tx) error {
	plan, err := sqliteMigrations()
	if err != nil {
		return err
	}
	return applySQLitePlan(ctx, tx, plan)
}

func applySQLitePlan(ctx context.Context, tx *sql.Tx, plan []sqliteVersion) error {
	history, err := inspectSQLite(ctx, tx, "main", plan)
	if err != nil {
		return err
	}
	switch {
	case history.legacy != "":
		if err := upgradeSQLite(ctx, tx, history.legacy, plan[0]); err != nil {
			return err
		}
		history.applied = 1
	case history.applied == 0:
		if _, err := tx.ExecContext(ctx, createSQLiteLedger); err != nil {
			return err
		}
	}
	for _, v := range plan[history.applied:] {
		if _, err := tx.ExecContext(ctx, v.body); err != nil {
			return fmt.Errorf("SQLite migration %s: %w", v.version, err)
		}
		if err := v.record(ctx, tx); err != nil {
			return err
		}
	}
	return nil
}

// ValidateSQLiteSnapshot checks a restored copy without creating tables or running migrations.
func ValidateSQLiteSnapshot(ctx context.Context, path string) error {
	db, err := sql.Open("sqlite", localdb.URI(path)+"?mode=ro")
	if err != nil {
		return err
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var result string
	if err := tx.QueryRowContext(ctx, "PRAGMA quick_check").Scan(&result); err != nil {
		return err
	}
	if result != "ok" {
		return errors.New("SQLite consistency check failed")
	}
	plan, err := sqliteMigrations()
	if err != nil {
		return err
	}
	history, err := inspectSQLite(ctx, tx, "main", plan)
	if err != nil {
		return err
	}
	if history == (sqliteHistory{}) {
		return errors.New("missing control plane migration history")
	}
	return nil
}
