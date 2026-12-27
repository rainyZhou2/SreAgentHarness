package localstore

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/work"
)

func TestProcessExitWithUncommittedWrite(t *testing.T) {
	const name = "exit.db"
	if os.Getenv("HARNESS_TEST_EXIT_WRITER") == "1" {
		st, err := Open(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, created, err := st.CreateRun(t.Context(), workReservation("committed")); err != nil || !created {
			t.Fatal("create", created, err)
		}
		tx, err := st.db.BeginTx(t.Context(), nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.ExecContext(t.Context(), "DELETE FROM objects"); err != nil {
			t.Fatal(err)
		}
		os.Exit(23)
	}

	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, executable, "-test.run=^TestProcessExitWithUncommittedWrite$")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "HARNESS_TEST_EXIT_WRITER=1")
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 23 {
		t.Fatalf("unexpected writer exit %v %s", err, out)
	}
	st, err := Open(filepath.Join(dir, name))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	var check string
	if err := st.db.QueryRowContext(ctx, "PRAGMA quick_check").Scan(&check); err != nil || check != "ok" {
		t.Fatal(check, err)
	}
	if run, created, err := st.CreateRun(ctx, workReservation("committed")); err != nil || created || run.ID == "" {
		t.Fatal("lost committed key", created, err)
	}
}

func TestSharedActivationRollsBackWithKernel(t *testing.T) {
	st, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ctx := t.Context()
	req := workReservation("activation")
	run, _, err := st.CreateRun(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	a := work.RunActivation{TenantID: run.TenantID, RunID: run.ID, WorkID: req.WorkOwner.WorkID, StageID: req.WorkOwner.StageID, Generation: req.WorkOwner.Generation}
	if _, err := st.db.ExecContext(ctx, `CREATE TABLE control_checks(id TEXT PRIMARY KEY);
	CREATE TRIGGER reject BEFORE INSERT ON objects WHEN NEW.kind='event' BEGIN SELECT RAISE(ABORT, 'reject'); END`); err != nil {
		t.Fatal(err)
	}
	activate := st.AuthorizedActivation(func(ctx context.Context, tx *sql.Tx, a work.RunActivation) error {
		_, err := tx.ExecContext(ctx, "INSERT INTO control_checks VALUES(?)", a.RunID)
		return err
	})
	if err := activate(ctx, a); err == nil {
		t.Fatal("acknowledged failed activation")
	}
	if got, err := st.GetRun(ctx, run.TenantID, run.ID); err != nil || got.Status != run.Status || got.Version != run.Version || len(st.RunnableRuns()) != 0 {
		t.Fatal(got.Status, err)
	}
	if _, err := st.db.ExecContext(ctx, "DROP TRIGGER reject"); err != nil {
		t.Fatal(err)
	}
	if err := activate(ctx, a); err != nil {
		t.Fatal(err)
	}
	var id string
	if err := st.db.QueryRowContext(ctx, "SELECT id FROM control_checks").Scan(&id); err != nil || id != run.ID || len(st.RunnableRuns()) != 1 {
		t.Fatal(id, err)
	}
}

func TestCompletedAttemptsStayOnDiskAcrossRetries(t *testing.T) {
	path := filepath.Join(t.TempDir(), "h.db")
	ctx := t.Context()
	st, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if st != nil {
			_ = st.Close()
		}
	}()
	run, _, err := st.CreateRun(ctx, domain.CreateRunRequest{TenantID: "t", GoalHash: "input"})
	if err != nil {
		t.Fatal(err)
	}
	l, err := st.ClaimStep(ctx, run.ID, "worker", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	st.mu.Lock()
	r := st.runs[run.ID]
	past := time.Now().Add(-time.Hour)
	r.LeaseUntil = &past
	st.saveRun(r)
	st.mu.Unlock()
	if n, err := st.RecoverExpiredLeases(ctx, 10); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(st.attempts) != 0 {
		t.Fatal("historical attempts loaded into active set")
	}
	if status, err := st.AttemptStatus(ctx, l); err != nil || status != "LOST" {
		t.Fatal(status, err)
	}
	next, err := st.ClaimStep(ctx, run.ID, "worker2", time.Minute)
	if err != nil || next.IdempotencyKey != l.IdempotencyKey || next.AttemptID == l.AttemptID {
		t.Fatal("retry identity lost", err)
	}
	if err := st.CommitSuccess(ctx, next, domain.StepSuccess{Complete: true}); err != nil {
		t.Fatal(err)
	}
	if len(st.attempts) != 0 {
		t.Fatal("completed attempt retained")
	}
	if status, err := st.AttemptStatus(ctx, next); err != nil || status != "SUCCEEDED" {
		t.Fatal(status, err)
	}
}
