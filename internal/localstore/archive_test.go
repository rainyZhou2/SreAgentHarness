package localstore

import (
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"go-sre-harness/internal/domain"
)

func TestArchiveAtomicReplay(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "h.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if s != nil {
			s.Close()
		}
	}()
	create := func() domain.Run {
		r, _, err := s.CreateRun(ctx, domain.CreateRunRequest{TenantID: "t", GoalRef: "g"})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	r, active := create(), create()
	if err := s.FailRun(ctx, "t", r.ID, "failed"); err != nil {
		t.Fatal(err)
	}
	before, err := s.ListEvents(ctx, "t", r.ID, 0, 100)
	if err != nil || len(before) < 2 {
		t.Fatal(before, err)
	}
	cutoff := now().Add(time.Hour)
	if report, err := ArchiveEvents(ctx, s.db, cutoff, 100, true); err != nil || report.Events != len(before) {
		t.Fatal(report, err)
	}
	if _, err := s.db.Exec(`CREATE TRIGGER reject_archive BEFORE UPDATE ON objects WHEN new.kind='event' BEGIN SELECT RAISE(ABORT,'refused');END`); err != nil {
		t.Fatal(err)
	}
	if _, err := ArchiveEvents(ctx, s.db, cutoff, 100, false); err == nil {
		t.Fatal("accepted failed write")
	}
	if _, err := s.db.Exec("DROP TRIGGER reject_archive"); err != nil {
		t.Fatal(err)
	}
	for i, n := range []int{1, len(before) - 1, 0} {
		report, err := ArchiveEvents(ctx, s.db, cutoff, []int{1, 100, 100}[i], false)
		if err != nil || report.Events != n {
			t.Fatal(report, err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	for i := range before {
		got, err := s.ListEvents(ctx, "t", r.ID, int64(i), 100)
		if err != nil || !reflect.DeepEqual(got, before[i:]) {
			t.Fatalf("page %d %v %v", i, got, err)
		}
	}
	if _, err := s.db.Exec("UPDATE event_archives SET body=x'00'"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ListEvents(ctx, "t", r.ID, 0, 100); err == nil {
		t.Fatal("corruption not detected")
	}
	if got, err := s.ListEvents(ctx, "t", active.ID, 0, 100); err != nil || len(got) == 0 {
		t.Fatal("active run touched", err)
	}
}
