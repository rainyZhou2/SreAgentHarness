package cpsql

import (
	"database/sql"
	"strings"
	"testing"
)

func TestBaselineMatchesUpgrade(t *testing.T) {
	base, err := OpenSQLite(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()
	old, err := sql.Open("sqlite", "file::memory:?_pragma=foreign_keys(1)")
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	old.SetMaxOpenConns(1)
	files, err := sqliteFiles.ReadDir("sqlite")
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range files {
		sqlText, err := sqliteFiles.ReadFile("sqlite/" + e.Name())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := old.Exec(string(sqlText)); err != nil {
			t.Fatal(e.Name(), err)
		}
	}
	schema := func(db *sql.DB) string {
		var schema string
		if err := db.QueryRow("SELECT group_concat(sql,';') FROM (SELECT sql FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%' AND name!='cp_schema_migrations' ORDER BY name)").Scan(&schema); err != nil {
			t.Fatal(err)
		}
		return strings.Join(strings.Fields(schema), " ")
	}
	if schema(old) != schema(base.DB()) {
		t.Fatal("fresh and upgraded schemas differ")
	}
	if _, err := base.DB().Exec("INSERT INTO cp_schema_migrations VALUES('9999_future',1)"); err != nil {
		t.Fatal(err)
	}
	if err := base.migrateSQLite(t.Context()); err == nil {
		t.Fatal("unknown schema accepted")
	}
}
