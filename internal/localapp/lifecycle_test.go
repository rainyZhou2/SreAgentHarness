package localapp

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"go-sre-harness/internal/artifact"
	"go-sre-harness/internal/localstore"
)

func TestPruneIgnoresLinkedTenant(t *testing.T) {
	dir := seedDir(t)
	outside := seedDir(t)
	if err := os.Symlink(filepath.Join(outside, "artifacts", "local"), filepath.Join(dir, "artifacts", "external")); err != nil {
		t.Fatal(err)
	}
	if _, err := Prune(dir, time.Hour, false); err != nil {
		t.Fatal(err)
	}
	if !fileExists(filepath.Join(outside, "artifacts/local/model-request/old")) {
		t.Fatal("escaped data directory")
	}
}
func TestPruneChecksDatabaseBeforeDeleting(t *testing.T) {
	dir := seedDir(t)
	t.Setenv("HARNESS_CONTROLPLANE_DB", filepath.Join(t.TempDir(), "missing.db"))
	if _, err := Prune(dir, time.Hour, false); err == nil {
		t.Fatal("accepted missing control plane")
	}
	if !fileExists(filepath.Join(dir, "artifacts/local/model-request/old")) {
		t.Fatal("deleted before validation")
	}
}

func TestAutomaticRetentionOptIn(t *testing.T) {
	dir := seedDir(t)
	store, err := localstore.Open(filepath.Join(dir, "harness.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	fs := &artifact.FS{Root: filepath.Join(dir, "artifacts")}
	at := time.Now()
	report, err := cleanupStorage(t.Context(), store, fs, LocalFile{}, at)
	if err != nil || report.replay.Files != 0 {
		t.Fatal(report, err)
	}
	report, err = cleanupStorage(t.Context(), store, fs, LocalFile{ReplayRetentionDays: 30}, at)
	if err != nil || report.replay.Files != 2 || !fileExists(filepath.Join(dir, "artifacts/local/result/a")) {
		t.Fatal(report, err)
	}
	report, err = cleanupStorage(t.Context(), store, fs, LocalFile{ReplayRetentionDays: 30}, at)
	if err != nil || report.replay.Files != 0 {
		t.Fatal(report, err)
	}
}

func TestStorageConfigurationRejectsNegativeOrOverflow(t *testing.T) {
	path := filepath.Join(t.TempDir(), "harness.local.json")
	for _, body := range []string{`{"event_archive_days":-1}`, `{"event_archive_days":36501}`, `{"active_run_limit":-1}`, `{"replay_retention_days":36501}`, `{"min_free_bytes":-1}`, `{"database_max_bytes":-1}`, `{"reasoning_retention_days":-1}`} {
		if err := os.WriteFile(path, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := loadLocalFile(path, true); err == nil {
			t.Fatal(body)
		}
	}
}

func TestStorageDoctorReportsBlockedWrites(t *testing.T) {
	dir := seedDir(t)
	checks := storageChecks(dir, LocalFile{DatabaseMaxBytes: 1024, ArtifactMaxBytes: 10, MinFreeBytes: 1 << 62}, 9)
	levels := map[string]Level{}
	for _, c := range checks {
		levels[c.Name] = c.Level
	}
	if levels["artifact quota"] != Warn || levels["kernel quota"] != Warn || levels["control plane quota"] != Warn || levels["disk reserve"] != Fail {
		t.Fatal(checks)
	}
}
