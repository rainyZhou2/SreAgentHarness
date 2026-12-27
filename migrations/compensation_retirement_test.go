package migrations

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"

	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/store/cpsql/pgdriver"
	"go-sre-harness/internal/work"
)

func TestCompensationRetirementSerializesWithNewActions(t *testing.T) {
	pool := freshDB(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	if err := Apply(ctx, pool); err != nil {
		t.Fatal(err)
	}
	store := cpsql.OpenPostgres(pgdriver.Wrap(pool))
	t.Cleanup(func() { _ = store.Close() })
	template := work.Builtin()[0]
	w, _, err := store.CreateWork(ctx, work.NewWork{TenantID: uuid.NewString(), Kind: template.Kind,
		Title: "Guard retirement", Goal: work.GoalSpec{Intent: "Verify retirement"},
		Template: template, IdempotencyKey: uuid.NewString(), Now: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	const insert = `INSERT INTO work_actions (id, tenant_id, work_id, generation, action_name,
		action_version, target_ref, plan_hash, intent_hash, effect_key, state, record, created_at, updated_at)
		VALUES ($1,$2,$3,1,'deployment.scale','1','deployment://acceptance/test',$1::uuid::text,$1::uuid::text,$1::uuid::text,$4,$5,now(),now())`
	const guarded = `{"compensates_id":"original","restore_effect_key":"effect"}`
	const retire = `SELECT approve_compensation_scheduler_retirement()`
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	id := uuid.NewString()
	if _, err := tx.Exec(ctx, insert, id, w.TenantID, w.ID, "WAITING_APPROVAL", guarded); err != nil {
		t.Fatal(err)
	}
	type decision struct {
		approved bool
		err      error
	}
	results := make(chan decision, 1)
	retiring, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}

	pid := retiring.Conn().PgConn().PID()
	go func() {
		var approved bool
		err := retiring.QueryRow(ctx, retire).Scan(&approved)
		retiring.Release()
		results <- decision{approved, err}
	}()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
waiting:
	for {
		select {
		case result := <-results:
			t.Fatalf("retirement finished before guarded insert committed: %+v", result)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-tick.C:
			var blocked bool
			if err := tx.QueryRow(ctx, `SELECT pg_backend_pid()=ANY(pg_blocking_pids($1))`, int32(pid)).Scan(&blocked); err != nil {
				t.Fatal(err)
			}
			if blocked {
				break waiting
			}
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if result := <-results; result.err != nil || result.approved {
		t.Fatalf("retirement allowed a pending compensation: %+v", result)
	}
	expectRetirement := func(expected bool) {
		t.Helper()
		var approved bool
		if err := pool.QueryRow(ctx, retire).Scan(&approved); err != nil || approved != expected {
			t.Fatalf("retirement returned %t, want %t: %v", approved, expected, err)
		}
	}
	for _, state := range []string{"DISPATCHED", "EFFECT_UNKNOWN", "MANUAL_RECOVERY", "APPLIED", "VERIFYING", "VERIFIED"} {
		if _, err := pool.Exec(ctx, `UPDATE work_actions SET state=$1 WHERE id=$2`, state, id); err != nil {
			t.Fatal(err)
		}
		expectRetirement(state == "VERIFIED")
	}
	expectRetirement(true)
	_, err = pool.Exec(ctx, insert, uuid.NewString(), w.TenantID, w.ID, "WAITING_APPROVAL", guarded)
	var rejected *pgconn.PgError
	if !errors.As(err, &rejected) || rejected.Code != "23514" {
		t.Fatalf("guarded compensation was not rejected after retirement: %v", err)
	}
	if _, err := pool.Exec(ctx, insert, uuid.NewString(), w.TenantID, w.ID, "READY", `{}`); err != nil {
		t.Fatalf("ordinary action was blocked by compensation retirement: %v", err)
	}
}

func TestUpgradeBaselineWithUnprivilegedOwner(t *testing.T) {
	pool := freshDB(t)
	ctx := t.Context()
	var superuser bool
	if err := pool.QueryRow(ctx, `SELECT rolsuper FROM pg_roles WHERE rolname=current_user`).Scan(&superuser); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if superuser {
		owner := "migration_" + uuid.NewString()[:8]
		if _, err := tx.Exec(ctx, "CREATE ROLE "+owner+"; GRANT CREATE,USAGE ON SCHEMA public TO "+owner+"; SET LOCAL ROLE "+owner); err != nil {
			t.Fatal(err)
		}
	}
	body, err := Source(baseline)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, string(body)); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "SET LOCAL app.tenant_id='one-tenant'"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `SELECT approve_compensation_scheduler_retirement()`); err == nil || !strings.Contains(err.Error(), "unscoped") {
		t.Fatalf("tenant-scoped session attempted global approval: %v", err)
	}
}
