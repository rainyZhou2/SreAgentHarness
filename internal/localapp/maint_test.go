package localapp

import (
	"archive/tar"
	"compress/gzip"
	"database/sql"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"go-sre-harness/internal/localstore"
	"go-sre-harness/internal/store/cpsql"
)

func seedDir(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "data")
	st, err := localstore.Open(filepath.Join(dir, "harness.db"))
	if err != nil {
		t.Fatal(err)
	}
	st.Close()
	cp, err := cpsql.OpenSQLite(filepath.Join(dir, "controlplane.db"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cp.DB().Exec("CREATE TABLE backup_marker(value INTEGER); INSERT INTO backup_marker VALUES (42)"); err != nil {
		t.Fatal(err)
	}
	cp.Close()
	if _, _, err := EnsureToken(dir); err != nil {
		t.Fatal(err)
	}
	put := func(rel, body string, age time.Duration) {
		p := filepath.Join(dir, rel)
		_ = os.MkdirAll(filepath.Dir(p), 0o700)
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		ts := time.Now().Add(-age)
		_ = os.Chtimes(p, ts, ts)
	}
	put("events/local/run1.jsonl", `{"seq":1}`+"\n", time.Hour)
	put("artifacts/local/result/a", "answer", 100*24*time.Hour)
	put("artifacts/local/model-request/old", "prompt-old", 100*24*time.Hour)
	put("artifacts/local/model-request/new", "prompt-new", time.Hour)
	put("artifacts/local/prompt-manifest/old", "m", 100*24*time.Hour)
	put("harness.local.json", `{}`, time.Hour)
	return dir
}

func TestBackupExcludesSecretsAndRestores(t *testing.T) {
	dir := seedDir(t)
	out := filepath.Join(t.TempDir(), "b.tar.gz")
	m, err := Backup(dir, out)
	if err != nil || m.Files < 6 || !m.HasControlPlane {
		t.Fatalf("backup: %+v %v", m, err)
	}
	// the archive holds no credentials
	f, _ := os.Open(out)
	gz, _ := gzip.NewReader(f)
	tr := tar.NewReader(gz)
	for {
		h, err := tr.Next()
		if err != nil {
			break
		}
		if secretFiles[h.Name] {
			t.Errorf("backup contains %s", h.Name)
		}
	}
	f.Close()
	if _, err := Backup(dir, out); err == nil {
		t.Fatal("must not overwrite an existing backup")
	}

	// Wipe an artifact and controlplane.db, restore, and check both are back and the token survived.
	_ = os.Remove(filepath.Join(dir, "artifacts/local/result/a"))
	_ = os.Remove(filepath.Join(dir, "controlplane.db"))
	_, tokBefore := readTok(t, dir)
	prev, rm, err := Restore(dir, out)
	if err != nil || prev == "" || !rm.HasControlPlane {
		t.Fatalf("restore: %q %+v %v", prev, rm, err)
	}
	if b, err := os.ReadFile(filepath.Join(dir, "artifacts/local/result/a")); err != nil || string(b) != "answer" {
		t.Fatalf("artifact not restored: %q %v", b, err)
	}
	if !fileExists(filepath.Join(dir, "controlplane.db")) {
		t.Fatal("controlplane.db not restored")
	}
	cp, err := cpsql.OpenSQLite(filepath.Join(dir, "controlplane.db"))
	if err != nil {
		t.Fatalf("restored controlplane database must open: %v", err)
	}
	var value int
	if err := cp.DB().QueryRow("SELECT value FROM backup_marker").Scan(&value); err != nil || value != 42 {
		t.Fatalf("missing control plane data: %d %v", value, err)
	}
	cp.Close()
	if _, tokAfter := readTok(t, dir); tokAfter != tokBefore {
		t.Fatal("restore must keep the installation's token")
	}
	if !fileExists(filepath.Join(prev, "harness.db")) {
		t.Fatal("the previous data must be kept, not deleted")
	}
	st, err := localstore.Open(filepath.Join(dir, "harness.db"))
	if err != nil {
		t.Fatalf("restored database must open: %v", err)
	}
	st.Close()
}

func readTok(t *testing.T, dir string) (string, string) {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, "token"))
	if err != nil {
		t.Fatal(err)
	}
	return dir, string(b)
}

func TestRestoreRejectsUnsafeArchives(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	bad := filepath.Join(t.TempDir(), "bad.tar.gz")
	f, _ := os.Create(bad)
	gz := gzip.NewWriter(f)
	tw := tar.NewWriter(gz)
	_ = tw.WriteHeader(&tar.Header{Name: "../escape", Mode: 0o600, Size: 1, Typeflag: tar.TypeReg})
	_, _ = tw.Write([]byte("x"))
	tw.Close()
	gz.Close()
	f.Close()
	if _, _, err := Restore(dir, bad); err == nil {
		t.Fatal("path traversal must be rejected")
	}
	notArchive := filepath.Join(t.TempDir(), "x")
	_ = os.WriteFile(notArchive, []byte("hello"), 0o600)
	if _, _, err := Restore(dir, notArchive); err == nil {
		t.Fatal("garbage must be rejected")
	}
	if fileExists(dir) {
		t.Fatal("a failed restore must not create or touch the data dir")
	}
}

func TestPruneOnlyOldReplayArtifacts(t *testing.T) {
	dir := seedDir(t)
	r, err := Prune(dir, 30*24*time.Hour, true)
	if err != nil || r.Files != 2 || !r.DryRun {
		t.Fatalf("dry run: %+v %v", r, err)
	}
	if !fileExists(filepath.Join(dir, "artifacts/local/model-request/old")) {
		t.Fatal("dry run must delete nothing")
	}
	r, err = Prune(dir, 30*24*time.Hour, false)
	if err != nil || r.Files != 2 {
		t.Fatalf("prune: %+v %v", r, err)
	}
	for rel, want := range map[string]bool{
		"artifacts/local/model-request/old":   false,
		"artifacts/local/prompt-manifest/old": false,
		"artifacts/local/model-request/new":   true, // recent
		"artifacts/local/result/a":            true, // results are never pruned
		"events/local/run1.jsonl":             true, // event logs are never pruned
	} {
		if fileExists(filepath.Join(dir, rel)) != want {
			t.Errorf("%s exists=%v want %v", rel, !want, want)
		}
	}
	if _, err := Prune(dir, 0, true); err == nil {
		t.Fatal("zero duration must be rejected")
	}
}

func TestLockRefusesSecondHolder(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("no flock")
	}
	dir := t.TempDir()
	rel, err := AcquireLock(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := AcquireLock(dir); err == nil {
		t.Fatal("a second holder must be refused")
	}
	if _, err := Prune(dir, time.Hour, true); err == nil {
		t.Fatal("maintenance must refuse while the harness runs")
	}
	rel()
	rel2, err := AcquireLock(dir)
	if err != nil {
		t.Fatalf("lock must be free after release: %v", err)
	}
	rel2()
}

func TestRestoreChecksControlPlaneBeforeReplacingData(t *testing.T) {
	dir := seedDir(t)
	kernel, err := os.ReadFile(filepath.Join(dir, "harness.db"))
	if err != nil {
		t.Fatal(err)
	}
	cp, err := os.ReadFile(filepath.Join(dir, "controlplane.db"))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name                     string
		flag                     bool
		kernel, payload          []byte
		corrupt, missingArtifact bool
	}{
		{name: "missing", flag: true, kernel: kernel},
		{name: "undeclared", kernel: kernel, payload: cp},
		{name: "truncated", flag: true, kernel: kernel, payload: cp[:80]},
		{name: "wrong database", flag: true, kernel: kernel, payload: kernel},
		{name: "checksum", flag: true, kernel: kernel, payload: cp, corrupt: true},
		{name: "swapped kernel", flag: true, kernel: cp, payload: cp},
		{name: "broken kernel", kernel: kernel[:80]},
		{name: "missing artifact", kernel: kernel, missingArtifact: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := seedDir(t)
			victim := filepath.Join(dir, "keep")
			if err := os.WriteFile(victim, []byte("keep"), 0600); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(t.TempDir(), "test.tgz")
			f, err := os.Create(path)
			if err != nil {
				t.Fatal(err)
			}
			gz := gzip.NewWriter(f)
			tw := tar.NewWriter(gz)
			m := BackupManifest{Format: backupFormat, SchemaVersion: localstore.SchemaVersion, HasControlPlane: tc.flag, Files: 1, Bytes: int64(len(tc.kernel))}
			if tc.missingArtifact {
				m.Files++
				m.Bytes++
			}
			put := func(name string, b []byte) {
				if err := tw.WriteHeader(&tar.Header{Name: name, Typeflag: tar.TypeReg, Size: int64(len(b))}); err != nil {
					t.Fatal(err)
				}
				if _, err := tw.Write(b); err != nil {
					t.Fatal(err)
				}
			}
			put("harness.db", tc.kernel)
			if tc.payload != nil {
				put("controlplane.db", tc.payload)
				m.Files++
				m.Bytes += int64(len(tc.payload))
			}
			mb, err := json.Marshal(m)
			if err != nil {
				t.Fatal(err)
			}
			put("manifest.json", mb)
			for _, w := range []io.Closer{tw, gz, f} {
				if err := w.Close(); err != nil {
					t.Fatal(err)
				}
			}
			if tc.corrupt {
				b, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				b[len(b)-8] ^= 1
				if err := os.WriteFile(path, b, 0600); err != nil {
					t.Fatal(err)
				}
			}
			if _, _, err := Restore(dir, path); err == nil || !fileExists(victim) {
				t.Fatalf("accepted invalid backup or touched live directory: %v", err)
			}
		})
	}
}

func TestLegacyBackupWithoutControlPlane(t *testing.T) {
	dir := seedDir(t)
	if err := os.Remove(filepath.Join(dir, "controlplane.db")); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "legacy.tgz")
	if m, err := Backup(dir, path); err != nil || m.HasControlPlane {
		t.Fatalf("backup: %+v %v", m, err)
	}
	dst := filepath.Join(t.TempDir(), "new")
	if _, m, err := Restore(dst, path); err != nil || m.HasControlPlane || fileExists(filepath.Join(dst, "controlplane.db")) {
		t.Fatalf("restore: %+v %v", m, err)
	}
}

func TestRestorePreservesExistingControlPlaneOnly(t *testing.T) {
	dir := seedDir(t)
	path := filepath.Join(t.TempDir(), "backup.tgz")
	if _, err := Backup(dir, path); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, "harness.db")); err != nil {
		t.Fatal(err)
	}
	prev, _, err := Restore(dir, path)
	if err != nil || prev == "" || !fileExists(filepath.Join(prev, "controlplane.db")) {
		t.Fatalf("previous database lost: %q %v", prev, err)
	}
}

func TestRestoreKeepsLiveDataWhenCredentialCannotBeRead(t *testing.T) {
	dir := seedDir(t)
	path := filepath.Join(t.TempDir(), "backup.tgz")
	if _, err := Backup(dir, path); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, "local.env"), 0700); err != nil {
		t.Fatal(err)
	}
	if _, _, err := Restore(dir, path); err == nil || !fileExists(filepath.Join(dir, "local.env")) {
		t.Fatalf("replaced installation despite unreadable credentials: %v", err)
	}
}

func TestBackupRejectsWrongControlPlane(t *testing.T) {
	dir := seedDir(t)
	kernel, err := os.ReadFile(filepath.Join(dir, "harness.db"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "controlplane.db"), kernel, 0600); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "backup.tgz")
	if _, err := Backup(dir, path); err == nil || fileExists(path) {
		t.Fatalf("produced an unusable backup: %v", err)
	}
}

func TestBackupChecksActualKernelVersion(t *testing.T) {
	for _, tc := range []struct {
		change  string
		allowed bool
	}{
		{"DROP TABLE meta", true},
		{"UPDATE meta SET value='999' WHERE key='schema_version'", false},
		{"UPDATE meta SET value='invalid' WHERE key='schema_version'", false},
	} {
		dir := seedDir(t)
		db, err := sql.Open("sqlite", filepath.Join(dir, "harness.db"))
		if err != nil {
			t.Fatal(err)
		}
		_, err = db.Exec(tc.change)
		closeErr := db.Close()
		if err != nil || closeErr != nil {
			t.Fatal(err, closeErr)
		}
		path := filepath.Join(t.TempDir(), "backup.tgz")
		_, err = Backup(dir, path)
		if (err == nil) != tc.allowed {
			t.Fatalf("backup after %s: %v", tc.change, err)
		}
		if tc.allowed {
			if _, _, err := Restore(filepath.Join(t.TempDir(), "dst"), path); err != nil {
				t.Fatal(err)
			}
		}
	}
}
