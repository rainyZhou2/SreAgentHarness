package cpsql

import (
	"database/sql"
	"path/filepath"
	"testing"
)

func TestImportFailureRollsBackSchema(t *testing.T) {
	path := filepath.Join(t.TempDir(), "control.db")
	cp, err := OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = cp.DB().Exec("CREATE VIEW unknown_view AS SELECT * FROM shared_capacity"); err != nil {
		t.Fatal(err)
	}
	if err = cp.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	defer db.Close()
	if err = ImportSQLite(t.Context(), db, path); err == nil {
		t.Fatal("lost custom view")
	}
	var count int
	if err = db.QueryRow("SELECT count(*) FROM sqlite_schema WHERE name='cp_schema_migrations'").Scan(&count); err != nil || count != 0 {
		t.Fatal(count, err)
	}
}
