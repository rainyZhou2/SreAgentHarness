package localapp

import (
	"os"
	"path/filepath"
	"testing"

	"go-sre-harness/internal/localstore"
	"go-sre-harness/internal/store/cpsql"
)

func TestSnapshotConfiguredAndSharedControlPlane(t *testing.T) {
	for _, tc := range []string{"external", "embedded"} {
		t.Run(tc, func(t *testing.T) {
			dir := t.TempDir()
			t.Setenv("HARNESS_CONTROLPLANE_DB", "")
			db, err := localstore.Open(filepath.Join(dir, "harness.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			var cp *cpsql.Store
			if tc == "external" {
				file := filepath.Join(t.TempDir(), "configured.db")
				t.Setenv("HARNESS_CONTROLPLANE_DB", file)
				if _, err := Backup(dir, filepath.Join(t.TempDir(), "missing.tgz")); err == nil {
					t.Fatal("missing configured database ignored")
				}
				cp, err = cpsql.OpenSQLite(file)
			} else {
				cp, err = cpsql.OpenSharedSQLite(t.Context(), db.SQLite())
			}
			if err != nil {
				t.Fatal(err)
			}
			defer cp.Close()
			if _, err := cp.DB().Exec("CREATE TABLE backup_check AS SELECT 27 AS id"); err != nil {
				t.Fatal(err)
			}
			archive := filepath.Join(t.TempDir(), "backup.tgz")
			m, err := Backup(dir, archive)
			if err != nil || m.HasControlPlane != (tc == "external") || m.EmbeddedControlPlane != (tc == "embedded") || m.Digest == "" {
				t.Fatal(m, err)
			}
			dst := filepath.Join(t.TempDir(), "restored")
			if tc == "external" {
				if _, err := BackupWithBase(dir, filepath.Join(t.TempDir(), "delta.tgz"), archive); err != nil {
					t.Fatal(err)
				}
				if _, _, err := Restore(dst, archive); err == nil {
					t.Fatal("ambiguous restore")
				}
				t.Setenv("HARNESS_CONTROLPLANE_DB", "")
			}
			if _, _, err := Restore(dst, archive); err != nil {
				t.Fatal(err)
			}
			name := "harness.db"
			if tc == "external" {
				name = "controlplane.db"
			} else if _, err := os.Stat(filepath.Join(dst, "controlplane.db")); !os.IsNotExist(err) {
				t.Fatal("unexpected second database")
			}
			restored, err := cpsql.OpenSQLite(filepath.Join(dst, name))
			if err != nil {
				t.Fatal(err)
			}
			defer restored.Close()
			var id int
			if err := restored.DB().QueryRow("select id from backup_check").Scan(&id); err != nil || id != 27 {
				t.Fatal(id, err)
			}
		})
	}
}

func TestIncrementalBackupRequiresVerifiedBase(t *testing.T) {
	dir := seedDir(t)
	baseDir := t.TempDir()
	base, inc := filepath.Join(baseDir, "base.gz"), filepath.Join(baseDir, "increment.gz")
	if _, err := Backup(dir, base); err != nil {
		t.Fatal(err)
	}
	m, err := BackupWithBase(dir, inc, base)
	if err != nil || m.Reused == 0 || m.BaseDigest == "" {
		t.Fatal(m, err)
	}
	dst := filepath.Join(baseDir, "dst")
	if _, _, err := Restore(dst, inc); err == nil {
		t.Fatal("restored without a base")
	}
	if _, _, err := RestoreWithBase(dst, inc, base); err != nil {
		t.Fatal(err)
	}
	bad := filepath.Join(baseDir, "wrong.gz")
	if err := os.WriteFile(filepath.Join(dir, "artifacts", "local", "prompt-manifest", "old"), []byte("changed"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := Backup(dir, bad); err != nil {
		t.Fatal(err)
	}
	if _, _, err := RestoreWithBase(dst, inc, bad); err == nil {
		t.Fatal("wrong base accepted")
	}
	if b, err := os.ReadFile(filepath.Join(dst, "artifacts", "local", "prompt-manifest", "old")); err != nil || string(b) != "m" {
		t.Fatal(string(b), err)
	}
}

func TestRestoreRefusesLinkedDestination(t *testing.T) {
	dir := seedDir(t)
	root := t.TempDir()
	path := filepath.Join(root, "dest")
	if err := os.Symlink(dir, path); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	archive := filepath.Join(root, "backup")
	if _, err := Backup(dir, archive); err != nil {
		t.Fatal(err)
	}
	if _, _, err := Restore(path, archive); err == nil {
		t.Fatal("replaced symlink")
	}
	if p, err := os.Readlink(path); err != nil || p != dir {
		t.Fatal(p, err)
	}
}
func TestBackupRefusesArchiveInArtifacts(t *testing.T) {
	dir := seedDir(t)
	if _, err := Backup(dir, filepath.Join(dir, "artifacts", "nested.tgz")); err == nil {
		t.Fatal("archive included itself")
	}
}

func TestBackupUsesConfiguredKernelAndRestoresToNewHome(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "custom.db")
	t.Setenv("HARNESS_LOCAL_DB", dbPath)
	t.Setenv("HARNESS_CONTROLPLANE_DB", "")
	db, err := localstore.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	archive := filepath.Join(t.TempDir(), "archive.tgz")
	if _, err := Backup(dir, archive); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(t.TempDir(), "new")
	if _, _, err := Restore(dst, archive); err == nil {
		t.Fatal("restore would continue to use old database")
	}
	t.Setenv("HARNESS_LOCAL_DB", "")
	if _, _, err := Restore(dst, archive); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dst, "harness.db")); err != nil {
		t.Fatal(err)
	}
}
