package localstore

import (
	"path/filepath"
	"strings"
	"testing"

	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/localdb"
)

func TestDatabaseFullRollsBackWorkingSet(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "small.db")
	s, err := OpenWithOptions(path, Options{Database: localdb.Limits{MaxBytes: 512 << 10}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	req := domain.CreateRunRequest{TenantID: "t", IdempotencyKey: "create", GoalRef: strings.Repeat("x", 600<<10)}
	if _, _, err = s.CreateRun(ctx, req); err == nil {
		t.Fatal("oversized transaction succeeded")
	}
	if len(s.runs) != 0 || len(s.runByKey) != 0 || len(s.steps) != 0 || len(s.RunnableRuns()) != 0 {
		t.Fatal("published uncommitted state")
	}
	req.GoalRef = "retry"
	if _, created, err := s.CreateRun(ctx, req); err != nil || !created {
		t.Fatal(created, err)
	}
}

func TestActiveRunLimitAllowsRetryAndDrain(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bounded.db")
	s, err := OpenWithOptions(path, Options{ActiveRunLimit: 1})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	req := domain.CreateRunRequest{TenantID: "t", IdempotencyKey: "existing", GoalRef: "goal"}
	run, _, err := s.CreateRun(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = OpenWithOptions(path, Options{ActiveRunLimit: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if got, created, err := s.CreateRun(ctx, req); err != nil || created || got.ID != run.ID {
		t.Fatal(got.ID, created, err)
	}
	req.IdempotencyKey = "new"
	if _, _, err := s.CreateRun(ctx, req); err == nil {
		t.Fatal("admitted above limit")
	}
	if len(s.RunnableRuns()) != 1 {
		t.Fatal("unexpected ready queue")
	}
	if err = s.FailRun(ctx, "t", run.ID, "release"); err != nil {
		t.Fatal(err)
	}
	if _, created, err := s.CreateRun(ctx, req); err != nil || !created {
		t.Fatal(created, err)
	}
}
