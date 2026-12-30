//go:build darwin || linux

package cpsql

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/store/cpsql/pgdriver"
	"go-sre-harness/internal/work"
)

const pausedLeaseSchema = "HARNESS_TEST_PAUSED_LEASE_SCHEMA"

func TestPostgresResumedScheduler(t *testing.T) {
	if schema := os.Getenv(pausedLeaseSchema); schema != "" {
		resumeClaim(t, schema)
		return
	}
	runStoreContract(t, true, func(t *testing.T, s *Store) {
		if s.d != Postgres {
			return
		}
		ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
		defer cancel()
		var schema string
		if err := s.db.QueryRowContext(ctx, "SELECT current_schema()").Scan(&schema); err != nil {
			t.Fatal(err)
		}
		rec := budgetAction(t, s, tenant(), "fenced", nil)
		if err := s.WakeWork(ctx, rec.TenantID, rec.WorkID, "ready", "system", "test", nil); err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestPostgresResumedScheduler$")
		cmd.Env = append(os.Environ(), pausedLeaseSchema+"="+schema)
		cmd.Stdin = strings.NewReader(fmt.Sprintln(rec.TenantID, rec.ID, os.Getpid()))
		var output bytes.Buffer
		cmd.Stdout, cmd.Stderr = &output, &output
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		defer func() {
			if cmd.ProcessState == nil {
				cancel()
				_ = cmd.Wait()
			}
		}()
		var state syscall.WaitStatus
		// Darwin also uses this status for continuation. Wait without WCONTINUED
		// so only an actual SIGSTOP can produce it.
		const stopped = syscall.WaitStatus(syscall.SIGSTOP<<8 | 0x7f)
		if pid, err := syscall.Wait4(cmd.Process.Pid, &state, syscall.WUNTRACED, nil); err != nil || pid != cmd.Process.Pid || state != stopped {
			cancel()
			_ = cmd.Wait()
			t.Fatalf("no suspension: %d %v %v %s", pid, state, err, output.String())
		}
		first, err := s.GetWork(ctx, rec.TenantID, rec.WorkID)
		if err != nil || first.LeaseOwner != "scheduler" || first.LeaseUntil == nil || first.LeaseEpoch != 1 {
			t.Fatalf("invalid first lease: %v", err)
		}
		var current work.Work
		poll := time.NewTicker(25 * time.Millisecond)
		defer poll.Stop()
		for current.ID == "" {
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case now := <-poll.C:
				rows, err := s.ClaimDueWorks(ctx, "scheduler", now, time.Minute, 1)
				if err != nil {
					t.Fatal(err)
				}
				if len(rows) > 0 {
					current = rows[0]
				}
			}
		}
		if current.ID != first.ID || current.Version != first.Version || current.LeaseEpoch != first.LeaseEpoch+1 {
			t.Fatal("takeover was not fenced")
		}
		if err := cmd.Process.Signal(syscall.SIGCONT); err != nil {
			t.Fatal(err)
		}
		if err := cmd.Wait(); err != nil || !strings.Contains(output.String(), "stale operations refused") {
			t.Fatalf("resumed process: %v %s", err, output.String())
		}
		after, err := s.GetWork(ctx, rec.TenantID, rec.WorkID)
		if err != nil || after.Version != current.Version || after.LastSeq != current.LastSeq || after.LeaseEpoch != current.LeaseEpoch || after.LeaseOwner != current.LeaseOwner || after.LeaseUntil == nil || !after.LeaseUntil.Equal(*current.LeaseUntil) {
			t.Fatalf("stale holder changed work: %v", err)
		}
		accepted, err := attemptDispatch(ctx, s, current, rec)
		if err != nil || accepted.State != action.StateDispatched || accepted.EffectKey != rec.EffectKey {
			t.Fatalf("current holder lost dispatch: %v", err)
		}
		t.Logf("scheduler stopped and resumed, lease %d -> %d, stale dispatch, mutation and release refused", first.LeaseEpoch, current.LeaseEpoch)
	})
}

func attemptDispatch(ctx context.Context, s *Store, w work.Work, rec action.Record) (action.Record, error) {
	now := time.Now().UTC()
	rec.State, rec.MayHaveDispatched, rec.DispatchedAt = action.StateDispatched, true, &now
	return s.ClaimDispatch(ctx, rec, rec.Version, action.DispatchClaim{LockUntil: now.Add(time.Minute),
		Authority: &action.WorkAuthority{WorkID: w.ID, ExpectedVersion: w.Version, LeaseOwner: w.LeaseOwner, LeaseEpoch: w.LeaseEpoch}})
}

func resumeClaim(t *testing.T, schema string) {
	var tn, id string
	var parent int
	if _, err := fmt.Scanln(&tn, &id, &parent); err != nil || parent != os.Getppid() || !strings.HasPrefix(schema, "contract_") {
		t.Fatal("expected isolated process")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cfg, err := pgxpool.ParseConfig(os.Getenv("HARNESS_PG_TEST_URL"))
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = pgx.Identifier{schema}.Sanitize()
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	s := OpenPostgres(pgdriver.Wrap(pool))
	defer s.Close()
	rec, err := s.GetAction(ctx, tn, id)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := s.ClaimDueWorks(ctx, "scheduler", time.Now(), time.Second, 1)
	if err != nil || len(rows) != 1 || rows[0].ID != rec.WorkID {
		t.Fatalf("claim failed: %v", err)
	}
	w := rows[0]
	if err := syscall.Kill(os.Getpid(), syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	if _, err := attemptDispatch(ctx, s, w, rec); !errors.Is(err, work.ErrLeaseLost) {
		t.Fatalf("stale dispatch: %v", err)
	}
	if _, err := s.ApplyWork(ctx, work.Mutation{TenantID: tn, WorkID: w.ID, ExpectedVersion: w.Version,
		LeaseOwner: w.LeaseOwner, LeaseEpoch: w.LeaseEpoch, ActorType: "system", ActorID: "scheduler",
		Events: []work.NewEvent{{Type: "work.stale"}}, Now: time.Now()}); !errors.Is(err, work.ErrLeaseLost) {
		t.Fatalf("stale commit: %v", err)
	}
	if err := s.ReleaseWork(ctx, tn, w.ID, w.LeaseOwner, w.LeaseEpoch, time.Now()); !errors.Is(err, work.ErrLeaseLost) {
		t.Fatalf("stale release: %v", err)
	}
	fmt.Println("stale operations refused")
}
