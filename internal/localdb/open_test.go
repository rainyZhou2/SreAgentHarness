package localdb

import (
	"errors"
	"math"
	"path/filepath"
	"testing"
)

func TestPageLimitSurvivesConnectionReplacement(t *testing.T) {
	path := filepath.Join(t.TempDir(), "history #1.db")
	db, err := Open(path, Limits{MaxBytes: 128 << 10})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.Exec("CREATE TABLE items(data BLOB);INSERT INTO items VALUES ('kept')"); err != nil {
		t.Fatal(err)
	}
	db.SetMaxIdleConns(0)
	if _, err = db.Exec("INSERT INTO items VALUES (zeroblob(200000))"); err == nil {
		t.Fatal("exceeded limit")
	}
	var value string
	if err = db.QueryRow("SELECT data FROM items").Scan(&value); err != nil || value != "kept" {
		t.Fatal(value, err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	if db, err = Open(path, Limits{MaxBytes: 4096}); err == nil {
		db.Close()
		t.Fatal("accepted oversized database")
	}
}

func TestDiskReservePreventsCreation(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "db"), Limits{MinFreeBytes: math.MaxInt64})
	if db != nil {
		db.Close()
	}
	if !errors.Is(err, ErrCapacity) {
		t.Fatal(err)
	}
}
