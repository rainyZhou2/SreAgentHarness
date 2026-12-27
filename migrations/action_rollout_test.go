package migrations_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/store/cpsql/pgdriver"
	"go-sre-harness/internal/work"
	"go-sre-harness/migrations"
)

func TestActionRecoveryPreservesCompensationAcrossReplicaVersions(t *testing.T) {
	pool := freshDB(t)
	ctx := context.Background()
	if err := migrations.ApplyUntil(ctx, pool, "0042_event_source_coverage"); err != nil {
		t.Fatal(err)
	}
	store := cpsql.OpenPostgres(pgdriver.Wrap(pool))
	t.Cleanup(func() { _ = store.Close() })
	var template work.Template
	for _, candidate := range work.Builtin() {
		if candidate.ID == "incident" {
			template = candidate
		}
	}
	w, _, err := store.CreateWork(ctx, work.NewWork{TenantID: uuid.NewString(), Kind: work.KindIncident,
		Title: "Recover a scale", Goal: work.GoalSpec{Intent: "Recover a scale"},
		Template: template, IdempotencyKey: uuid.NewString(), Now: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	create := func(record string) (string, error) {
		t.Helper()
		id := uuid.NewString()
		_, err := pool.Exec(ctx, `INSERT INTO work_actions (id, tenant_id, work_id, generation, action_name,
			action_version, target_ref, plan_hash, intent_hash, effect_key, state, record, created_at, updated_at)
			VALUES ($1,$2,$3,1,'deployment.scale','1','deployment://acceptance/test',$4,$4,$4,'READY',$5,now(),now())`,
			id, w.TenantID, w.ID, id, record)
		return id, err
	}
	legacy, err := create(`{"compensates_id":"original"}`)
	if err != nil {
		t.Fatal(err)
	}
	if err := migrations.Apply(ctx, pool); err != nil {
		t.Fatal(err)
	}
	requireBlocked := func(err error) {
		t.Helper()
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "23514" {
			t.Fatalf("expected a compensation compatibility constraint violation, got %v", err)
		}
	}
	_, err = create(`{"compensates_id":"original"}`)
	requireBlocked(err)
	_, err = pool.Exec(ctx, `UPDATE work_actions SET state='DISPATCHED' WHERE id=$1`, legacy)
	requireBlocked(err)

	guarded, err := create(`{"compensates_id":"original","restore_effect_key":"effect"}`)
	if err != nil {
		t.Fatal(err)
	}
	claim, err := pool.Exec(ctx, `UPDATE agent_works SET lease_owner='legacy', lease_until=now()+interval '1 minute'
		WHERE tenant_id=$1 AND id=$2`, w.TenantID, w.ID)
	if err != nil || claim.RowsAffected() != 0 {
		t.Fatalf("legacy scheduler claimed guarded compensation Work: %v (%v)", claim, err)
	}
	claimed, err := store.ClaimQueue(ctx, "compatible", "", time.Now().Add(time.Second), time.Minute, 1)
	if err != nil || len(claimed) != 1 || claimed[0].ID != w.ID {
		t.Fatalf("compatible scheduler did not claim the Work: %+v (%v)", claimed, err)
	}
	_, err = pool.Exec(ctx, `UPDATE work_actions SET state='DISPATCHED', record=record-'restore_effect_key' WHERE id=$1`, guarded)
	requireBlocked(err)
	_, err = pool.Exec(ctx, `UPDATE work_actions SET state='DISPATCHED' WHERE id=$1`, guarded)
	if err != nil {
		t.Fatal(err)
	}
	_, err = pool.Exec(ctx, `UPDATE work_actions SET state='APPLIED', record=record-'restore_effect_key' WHERE id=$1`, guarded)
	requireBlocked(err)
	_, err = pool.Exec(ctx, `UPDATE work_actions SET state='APPLIED' WHERE id=$1`, guarded)
	if err != nil {
		t.Fatal(err)
	}
	_, err = pool.Exec(ctx, `UPDATE work_actions SET state=$1 WHERE id=$2`, action.StateVerified, guarded)
	if err != nil {
		t.Fatal(err)
	}
	claim, err = pool.Exec(ctx, `UPDATE agent_works SET lease_owner='legacy', lease_until=now()+interval '1 minute'
		WHERE tenant_id=$1 AND id=$2`, w.TenantID, w.ID)
	if err != nil || claim.RowsAffected() != 1 {
		t.Fatalf("settled compensation still excluded legacy scheduling: %v (%v)", claim, err)
	}
}
