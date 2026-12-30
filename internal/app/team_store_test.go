package app

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"go-sre-harness/internal/api"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/obs"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/store/cpsql/pgdriver"
	"go-sre-harness/internal/store/pg"
	"go-sre-harness/internal/store/pgmetrics"
	"go-sre-harness/internal/work"
	"go-sre-harness/internal/workengine"
	"go-sre-harness/migrations"
)

func TestPostgresStorageSettingsFailClosed(t *testing.T) {
	for name, value := range map[string]string{
		"HARNESS_DB_TX_RETRIES":          "1000",
		"HARNESS_MAX_RUNNING_PER_TENANT": "-1",
		"HARNESS_DB_IDLE_TX_TIMEOUT":     "5us",
		"HARNESS_DB_LOCK_TIMEOUT":        "garbage",
		"HARNESS_DB_STATEMENT_TIMEOUT":   "900h",
	} {
		t.Run(name, func(t *testing.T) {
			env := func(k string) string {
				switch k {
				case name:
					return value
				case "HARNESS_DATABASE_URL":
					return "postgres://invalid:bad%zz@localhost/db"
				}
				return ""
			}
			if err := Run(t.Context(), "migrate", env, slog.Default()); err == nil || !strings.Contains(err.Error(), name) || strings.Contains(err.Error(), "bad%zz") {
				t.Fatalf("expected redacted configuration error for %s", name)
			}
		})
	}
}

func singleWriterPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	raw := os.Getenv("HARNESS_PG_TEST_URL")
	if raw == "" {
		t.Skip("HARNESS_PG_TEST_URL not set")
	}
	cfg, err := pgxpool.ParseConfig(raw)
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = 1
	pg.ConfigureWriter(cfg)
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err := migrations.Apply(t.Context(), pool); err != nil {
		t.Fatal(err)
	}
	return pool
}

func TestTeamActivationWithSingleConnection(t *testing.T) {
	pool := singleWriterPool(t)
	ctx := t.Context()
	tenant := cpkit.NewID()
	control := cpsql.OpenPostgres(pgdriver.Wrap(pool))
	defer control.Close()
	kernel := pg.New(pool, pg.Config{})
	var template work.Template
	for _, candidate := range work.Builtin() {
		if candidate.ID == "incident" {
			template = candidate
		}
	}
	w, _, err := control.CreateWork(ctx, work.NewWork{TenantID: tenant, Kind: work.KindIncident, Title: "errors",
		Goal: work.GoalSpec{Intent: "mitigate", SubjectRefs: []string{"service://prod/api"}}, Template: template, IdempotencyKey: cpkit.NewID()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE agent_works SET lease_owner='driver',lease_epoch=1,lease_until=clock_timestamp()+interval '1 minute' WHERE tenant_id=$1 AND id=$2`, tenant, w.ID); err != nil {
		t.Fatal(err)
	}
	if err := kernel.EnsureProfile(ctx, tenant, "p", 1, []byte("{}")); err != nil {
		t.Fatal(err)
	}
	stage, _ := w.CurrentStage()
	run, _, err := kernel.CreateRun(ctx, domain.CreateRunRequest{TenantID: tenant, ProfileID: "p", ProfileVersion: 1, InitiatorID: "work:" + w.ID, InitiatorType: "work", IdempotencyKey: cpkit.NewID(), GoalRef: "goal", GoalHash: "hash", PendingActivation: true,
		WorkOwner: &domain.WorkRunOwner{WorkID: w.ID, Generation: w.Generation, StageID: stage.ID}})
	if err != nil {
		t.Fatal(err)
	}
	active := work.StatusActive
	w, err = control.ApplyWork(ctx, work.Mutation{TenantID: tenant, WorkID: w.ID, ExpectedVersion: w.Version, LeaseOwner: "driver", LeaseEpoch: 1, ActorType: "system", ActorID: "driver", Status: &active,
		Links: []work.RunLink{{RunID: run.ID, Role: work.RoleOwner, StageID: stage.ID, Generation: w.Generation}}})
	if err != nil {
		t.Fatal(err)
	}
	req := work.RunActivation{TenantID: tenant, WorkID: w.ID, RunID: run.ID, Generation: w.Generation, StageID: stage.ID, ExpectedVersion: w.Version, LeaseOwner: "driver", LeaseEpoch: 1}
	runs := workengine.KernelRuns{Server: &api.Server{Store: kernel}, SharedActivation: teamActivation(kernel, control)}
	stale := req
	stale.ExpectedVersion++
	if err := runs.ActivateRun(ctx, stale); !errors.Is(err, work.ErrVersionConflict) {
		t.Fatalf("stale activation: %v", err)
	}
	check := func(status domain.RunStatus, n int) {
		t.Helper()
		var current domain.RunStatus
		var events, wakes int
		err := pool.QueryRow(ctx, `SELECT status,(SELECT count(*) FROM run_events WHERE run_id=$1 AND event_type='run.activated'),
			(SELECT count(*) FROM outbox_messages WHERE aggregate_id=$1) FROM agent_runs WHERE id=$1`, run.ID).Scan(&current, &events, &wakes)
		if err != nil || current != status || events != n || wakes != n {
			t.Fatalf("status=%s events=%d wakes=%d: %v", current, events, wakes, err)
		}
	}
	expired := kernel.AuthorizedActivation(func(ctx context.Context, tx pgx.Tx, req work.RunActivation) (time.Time, error) {
		if _, err := cpsql.CheckActivationTx(ctx, control, tx.QueryRow, req); err != nil {
			return time.Time{}, err
		}
		_, err := tx.Exec(ctx, "UPDATE agent_works SET lease_owner='changed' WHERE tenant_id=$1 AND id=$2", req.TenantID, req.WorkID)
		return time.Unix(1, 0), err
	})
	if err := expired(ctx, req); !errors.Is(err, work.ErrLeaseLost) {
		t.Fatalf("expired activation: %v", err)
	}
	if err := control.CheckRunActivation(ctx, req); err != nil {
		t.Fatalf("authority update escaped rollback: %v", err)
	}
	check(domain.RunPendingActivation, 0)
	bounded, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	for range 2 {
		if err := runs.ActivateRun(bounded, req); err != nil {
			t.Fatal(err)
		}
		check(domain.RunQueued, 1)
	}
}

func TestTeamPoolSaturationAndCleanup(t *testing.T) {
	pool := singleWriterPool(t)
	settings, err := databaseConfig(func(key string) string {
		switch key {
		case "HARNESS_DB_LOCK_TIMEOUT":
			return "350ms"
		case "HARNESS_DB_STATEMENT_TIMEOUT":
			return "4s"
		case "HARNESS_DB_TX_RETRIES":
			return "-1"
		}
		return ""
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := settings.writer("postgres://invalid:bad%zz@localhost/db"); err == nil || strings.Contains(err.Error(), "bad%zz") {
		t.Fatal("invalid database URL not redacted")
	}
	store := settings.control(pool, nil)
	if store.LockTimeout != 350*time.Millisecond || store.StatementTimeout != 4*time.Second || store.TxRetries != -1 {
		t.Fatal("control plane missed overrides")
	}
	reg := obs.NewRegistry()
	pgmetrics.Pool(reg, pool)
	func() {
		conn, err := pool.Acquire(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Release()
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		if err := store.DB().PingContext(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("saturation: %v", err)
		}
		var metrics strings.Builder
		reg.Write(t.Context(), &metrics)
		for _, want := range []string{`harness_db_pool_connections{state="acquired"} 1`, "harness_db_pool_limit 1", "harness_db_pool_canceled_acquires 1"} {
			if !strings.Contains(metrics.String(), want) {
				t.Fatalf("missing %s in %s", want, metrics.String())
			}
		}
	}()
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if err := store.DB().PingContext(t.Context()); err == nil {
		t.Fatal("control handle still open")
	}
	if err := pool.Ping(t.Context()); err != nil {
		t.Fatalf("handle closed the shared pool: %v", err)
	}
}
