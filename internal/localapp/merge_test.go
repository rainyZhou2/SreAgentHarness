package localapp

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	"go-sre-harness/internal/localstore"
	"go-sre-harness/internal/store/cpsql"
)

func splitStore(t *testing.T) string {
	t.Helper()
	t.Setenv("HARNESS_LOCAL_DB", "")
	t.Setenv("HARNESS_CONTROLPLANE_DB", "")
	src := t.TempDir()
	k, err := localstore.Open(filepath.Join(src, "harness.db"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = k.SQLite().Exec("INSERT INTO meta VALUES ('probe','original')"); err != nil {
		t.Fatal(err)
	}
	if err = k.Close(); err != nil {
		t.Fatal(err)
	}
	s, err := cpsql.OpenSQLite(filepath.Join(src, "controlplane.db"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.DB().Exec("INSERT INTO shared_capacity VALUES ('target',42)"); err != nil {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, err = EnsureToken(src); err != nil {
		t.Fatal(err)
	}
	return src
}

func TestMergeLocalPreservesBothStores(t *testing.T) {
	src := splitStore(t)
	dst := filepath.Join(t.TempDir(), "combined")
	rel, err := AcquireLock(src)
	if err != nil {
		t.Fatal(err)
	}
	if err = Merge(t.Context(), src, dst); err == nil {
		t.Fatal("merged a live store")
	}
	rel()
	if err = Merge(t.Context(), src, dst); err != nil {
		t.Fatal(err)
	}
	if !fileExists(filepath.Join(src, "controlplane.db")) || fileExists(filepath.Join(dst, "controlplane.db")) || fileExists(filepath.Join(dst, "token")) {
		t.Fatal("unexpected database or credential layout")
	}
	k, err := localstore.Open(filepath.Join(dst, "harness.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	var ok int
	if err = k.SQLite().QueryRow("SELECT count(*) FROM shared_capacity,meta WHERE device_key='target' AND verified_at=42 AND key='probe' AND value='original'").Scan(&ok); err != nil || ok != 1 {
		t.Fatal(err, ok)
	}
	if err = Merge(t.Context(), src, dst); err == nil {
		t.Fatal("overwrote destination")
	}
}
func TestMergeRejectsUnknownTablesAndNestedDestination(t *testing.T) {
	src := splitStore(t)
	if err := Merge(t.Context(), src, filepath.Join(src, "sub")); err == nil {
		t.Fatal("nested output")
	}
	db, err := sql.Open("sqlite", filepath.Join(src, "controlplane.db"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec("CREATE TABLE unsupported(id TEXT)"); err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(t.TempDir(), "merged")
	if err = Merge(t.Context(), src, dst); err == nil {
		t.Fatal("silently dropped unknown table")
	}
	if _, err = os.Stat(dst); !os.IsNotExist(err) {
		t.Fatal("published incomplete database")
	}
}

func TestMergeUpgradesOnlyStagedKernelAndLocksExternalControl(t *testing.T) {
	src := splitStore(t)
	path := filepath.Join(src, "harness.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec("UPDATE meta SET value='4' WHERE key='schema_version'"); err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	ext := filepath.Join(t.TempDir(), "custom #control.db")
	if err = os.Rename(filepath.Join(src, "controlplane.db"), ext); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HARNESS_CONTROLPLANE_DB", ext)
	dest := filepath.Join(t.TempDir(), "new")
	unlock, err := lockFile(ext + ".lock")
	if err != nil {
		t.Fatal(err)
	}
	err = Merge(t.Context(), src, dest)
	unlock()
	if err == nil {
		t.Fatal("merged externally owned control plane")
	}
	if err = Merge(t.Context(), src, dest); err != nil {
		t.Fatal(err)
	}
	if v, err := localstore.InspectSQLite(t.Context(), path); err != nil || v != 4 {
		t.Fatal("source updated", v, err)
	}
	if v, err := localstore.InspectSQLite(t.Context(), filepath.Join(dest, "harness.db")); err != nil || v != localstore.SchemaVersion {
		t.Fatal(v, err)
	}
}
