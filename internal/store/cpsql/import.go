package cpsql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"go-sre-harness/internal/localdb"
)

// ImportSQLite copies an upgraded, offline control plane into an empty shared
// schema. Only the destination is written, including the migration ledger.
func ImportSQLite(ctx context.Context, db *sql.DB, snapshot string) (err error) {
	if db == nil || db.Stats().MaxOpenConnections != 1 || snapshot == "" {
		return errors.New("offline import requires a single writer and source snapshot")
	}
	plan, err := sqliteMigrations()
	if err != nil {
		return err
	}
	tables := []string{"cp_schema_migrations"}
	for _, obj := range plan[len(plan)-1].objects {
		if obj.kind == "table" {
			tables = append(tables, obj.name)
		}
	}
	slices.Sort(tables)
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	if _, err = conn.ExecContext(ctx, "ATTACH DATABASE ? AS legacy", localdb.URI(snapshot)+"?mode=ro"); err != nil {
		return err
	}
	defer func() {
		detach, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_, e := conn.ExecContext(detach, "DETACH DATABASE legacy")
		err = errors.Join(err, e)
	}()
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "PRAGMA defer_foreign_keys=ON"); err != nil {
		return err
	}
	var exists bool
	if err = tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM main.sqlite_schema WHERE name='cp_schema_migrations')").Scan(&exists); err != nil {
		return err
	}
	if exists {
		return errors.New("destination already contains a control plane")
	}
	history, err := inspectSQLite(ctx, tx, "legacy", plan)
	if err != nil {
		return err
	}
	if history.applied != len(plan) {
		return errors.New("offline import requires an upgraded SQLite snapshot")
	}
	if err = applySQLitePlan(ctx, tx, plan); err != nil {
		return err
	}
	var count int
	if err = tx.QueryRowContext(ctx, "SELECT count(*) FROM legacy.sqlite_schema WHERE type='table' AND name NOT GLOB 'sqlite_*'").Scan(&count); err != nil {
		return err
	}
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT type,name FROM legacy.sqlite_schema WHERE name NOT GLOB 'sqlite_*' EXCEPT SELECT type,name FROM main.sqlite_schema)`).Scan(&exists); err != nil {
		return err
	}
	if exists || count != len(tables) {
		return errors.New("unexpected control plane schema objects")
	}
	// event_inbox sorts before event_source_coverage, so insert triggers
	// cannot invalidate coverage while reloading historical events.
	for _, table := range tables {
		var same bool
		if err = tx.QueryRowContext(ctx, `SELECT NOT EXISTS(SELECT cid,name,type,"notnull",pk FROM pragma_table_info(?, 'main') EXCEPT SELECT cid,name,type,"notnull",pk FROM pragma_table_info(?, 'legacy')) AND (SELECT count(*) FROM pragma_table_info(?, 'main'))=(SELECT count(*) FROM pragma_table_info(?, 'legacy'))`, table, table, table, table).Scan(&same); err != nil {
			return err
		}
		if !same {
			return fmt.Errorf("incompatible table %s", table)
		}
		name := "\"" + strings.ReplaceAll(table, "\"", "\"\"") + "\""
		if table == "cp_schema_migrations" {
			if _, err = tx.ExecContext(ctx, "DELETE FROM main."+name); err != nil {
				return err
			}
		}
		if _, err = tx.ExecContext(ctx, "INSERT INTO main."+name+" SELECT * FROM legacy."+name); err != nil {
			return fmt.Errorf("copy %s: %w", table, err)
		}
		if err = tx.QueryRowContext(ctx, "SELECT (SELECT count(*) FROM main."+name+")=(SELECT count(*) FROM legacy."+name+") AND NOT EXISTS(SELECT * FROM legacy."+name+" EXCEPT SELECT * FROM main."+name+")").Scan(&same); err != nil {
			return err
		}
		if !same {
			return fmt.Errorf("verification failed for %s", table)
		}
	}
	var violations int
	if err = tx.QueryRowContext(ctx, "SELECT count(*) FROM pragma_foreign_key_check").Scan(&violations); err != nil {
		return err
	}
	if violations != 0 {
		return errors.New("control plane foreign key violations")
	}
	return tx.Commit()
}
