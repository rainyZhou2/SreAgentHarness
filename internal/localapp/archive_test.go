package localapp

import (
	"path/filepath"
	"testing"
	"time"

	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/localstore"
)

func TestOfflineArchiveRejectsBusyAndCorruptHistory(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "harness.db")
	db, err := localstore.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	r, _, err := db.CreateRun(t.Context(), domain.CreateRunRequest{TenantID: "t", GoalRef: "g"})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.FailRun(t.Context(), "t", r.ID, "failed"); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	unlock, err := AcquireLock(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Archive(t.Context(), dir, time.Nanosecond, 100, false); err == nil {
		t.Fatal("accepted busy store")
	}
	unlock()
	for _, dry := range []bool{true, false} {
		if rep, err := Archive(t.Context(), dir, time.Nanosecond, 100, dry); err != nil || rep.Events == 0 || rep.DryRun != dry {
			t.Fatal(rep, err)
		}
	}
	if _, err := Backup(dir, filepath.Join(t.TempDir(), "good")); err != nil {
		t.Fatal(err)
	}
	db, err = localstore.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.SQLite().Exec("UPDATE event_archives SET body=x'bad0'"); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(t.TempDir(), "bad")
	if _, err := Backup(dir, out); err == nil || fileExists(out) {
		t.Fatal("published corrupt archive")
	}
}

func TestAutomaticArchiveOptIn(t *testing.T) {
	dir := t.TempDir()
	st, err := localstore.Open(filepath.Join(dir, "harness.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	r, _, err := st.CreateRun(t.Context(), domain.CreateRunRequest{TenantID: "t", GoalRef: "goal"})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.FailRun(t.Context(), "t", r.ID, "failed"); err != nil {
		t.Fatal(err)
	}
	for i, days := range []int{0, 1, 1} {
		report, err := cleanupStorage(t.Context(), st, nil, LocalFile{EventArchiveDays: days}, time.Now().Add(48*time.Hour))
		if err != nil || (report.archive.Events > 0) != (i == 1) {
			t.Fatal(i, report, err)
		}
	}
}
