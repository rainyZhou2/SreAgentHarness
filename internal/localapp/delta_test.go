package localapp

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"

	"go-sre-harness/internal/localstore"
)

func TestDatabaseIncrementalBackup(t *testing.T) {
	dir := seedDir(t)
	root := t.TempDir()
	base, inc := filepath.Join(root, "base"), filepath.Join(root, "inc")
	db, err := localstore.Open(filepath.Join(dir, "harness.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.SQLite().Exec("CREATE TABLE sample(id integer primary key,data blob);INSERT INTO sample VALUES (1,randomblob(1048576)),(2,randomblob(1048576))"); err != nil {
		t.Fatal(err)
	}
	if _, err := Backup(dir, base); err != nil {
		t.Fatal(err)
	}
	if _, err = db.SQLite().Exec("UPDATE sample SET data=randomblob(8192) WHERE id=2"); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, "artifacts/local/model-request/new")); err != nil {
		t.Fatal(err)
	}
	m, err := BackupWithBase(dir, inc, base)
	if err != nil || m.DeltaFiles < 1 || m.SavedBytes < 900000 {
		t.Fatal(m, err)
	}
	dest := filepath.Join(root, "restored")
	if _, _, err = RestoreWithBase(dest, inc, base); err != nil {
		t.Fatal(err)
	}
	if fileExists(filepath.Join(dest, "artifacts/local/model-request/new")) {
		t.Fatal("deleted artifact restored")
	}
	if info, err := os.Stat(filepath.Join(dest, "artifacts/local/model-request/old")); err != nil || time.Since(info.ModTime()) < 90*24*time.Hour {
		t.Fatal("lost retention age", err)
	}
	replica, err := localstore.Open(filepath.Join(dest, "harness.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer replica.Close()
	for _, id := range []int{1, 2} {
		var want, got []byte
		if err := db.SQLite().QueryRow("SELECT data FROM sample WHERE id=?", id).Scan(&want); err != nil {
			t.Fatal(err)
		}
		if err := replica.SQLite().QueryRow("SELECT data FROM sample WHERE id=?", id).Scan(&got); err != nil || !bytes.Equal(got, want) {
			t.Fatal(id, err)
		}
	}
}

func TestDeltaRejectsMalformedMap(t *testing.T) {
	b := backupBase{root: t.TempDir()}
	if err := os.Mkdir(filepath.Join(b.root, "base"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(b.file("db"), []byte("old"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, bad := range [][]byte{{2}, {0, 1}, {1, 1}, {}} {
		var out bytes.Buffer
		if err := b.apply("db", &out, bytes.NewReader(bad), 3, int64(len(bad))); err == nil {
			t.Fatal("accepted malformed delta", bad)
		}
	}
}

func TestIncrementalEventAppend(t *testing.T) {
	dir := seedDir(t)
	file := filepath.Join(dir, "events/local/run1.jsonl")
	content := bytes.Repeat([]byte("event\n"), 50000)
	if err := os.WriteFile(file, content, 0600); err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	base, inc, dst := filepath.Join(root, "base"), filepath.Join(root, "inc"), filepath.Join(root, "dst")
	if _, err := Backup(dir, base); err != nil {
		t.Fatal(err)
	}
	content = append(content, []byte("more\n")...)
	if err := os.WriteFile(file, content, 0600); err != nil {
		t.Fatal(err)
	}
	m, err := BackupWithBase(dir, inc, base)
	if err != nil || m.DeltaFiles != 3 {
		t.Fatal(m, err)
	}
	if _, _, err = RestoreWithBase(dst, inc, base); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dst, "events/local/run1.jsonl"))
	if err != nil || !bytes.Equal(data, content) {
		t.Fatal("changed log missing", err)
	}
}
