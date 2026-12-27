package migrations_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/store/cpsql/pgdriver"
	"go-sre-harness/internal/work"
	"go-sre-harness/migrations"
)

func TestUpgradeRecoversCancelledGenerationAfterReopen(t *testing.T) {
	pool := freshDB(t)
	ctx := context.Background()
	if err := migrations.ApplyUntil(ctx, pool, "0038_event_recovery"); err != nil {
		t.Fatal(err)
	}
	store := cpsql.OpenPostgres(pgdriver.Wrap(pool))
	t.Cleanup(func() { _ = store.Close() })
	tenant := uuid.NewString()
	start := time.Now().Add(-time.Hour).UTC()
	var tpl work.Template
	for _, candidate := range work.Builtin() {
		if candidate.ID == "incident" {
			tpl = candidate
		}
	}
	create := func(key string, at time.Time) work.Work {
		w, _, err := store.CreateWork(ctx, work.NewWork{TenantID: tenant, Kind: work.KindIncident,
			Title: key, Goal: work.GoalSpec{Intent: key}, Template: tpl, IdempotencyKey: key, Now: at})
		if err != nil {
			t.Fatal(err)
		}
		return w
	}
	parent := create("parent", start)
	older := create("existing child", start.Add(time.Minute))
	newer := create("new child", start.Add(4*time.Minute))
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`UPDATE agent_works SET parent_work_id=$1, root_work_id=$1, depth=1 WHERE tenant_id=$2 AND id IN ($3,$4)`,
		parent.ID, tenant, older.ID, newer.ID)
	exec(`UPDATE agent_works SET status='ACTIVE', generation=2, last_event_seq=2 WHERE tenant_id=$1 AND id=$2`,
		tenant, parent.ID)
	exec(`INSERT INTO work_events (tenant_id,work_id,event_seq,event_id,type,actor_type,payload,occurred_at,received_at)
		VALUES ($1,$2,2,$3,'work.status_changed','user','{"to":"CANCELLED","generation":1}',$4,$4)`,
		tenant, parent.ID, uuid.NewString(), start.Add(2*time.Minute))
	exec(`INSERT INTO admission_budgets (tenant_id,queue,resource,capacity,reserved)
		VALUES ($1,'test','model_run',2,1)`, tenant)
	oldReservation := uuid.NewString()
	exec(`INSERT INTO admission_reservations
		(tenant_id,reservation_id,work_id,idempotency_key,queue,resource,units,fence_token,owner,status,expires_at)
		VALUES ($1,$2,$3,$4,'test','model_run',1,1,'test','ACTIVE',$5)`,
		tenant, oldReservation, older.ID, "stage:"+older.ID+":g1:diagnose:tenant", start.Add(time.Hour))
	if err := migrations.ApplyUntil(ctx, pool, "0040_action_open_targets"); err != nil {
		t.Fatal(err)
	}
	overlapReservation := uuid.NewString()
	exec(`INSERT INTO admission_reservations
		(tenant_id,reservation_id,work_id,idempotency_key,queue,resource,units,fence_token,owner,status,expires_at)
		VALUES ($1,$2,$3,$4,'test','model_run',1,1,'old-binary','ACTIVE',$5)`,
		tenant, overlapReservation, newer.ID, "stage:"+newer.ID+":g1:diagnose:queue", start.Add(time.Hour))
	if err := migrations.Apply(ctx, pool); err != nil {
		t.Fatal(err)
	}
	var generation int
	for _, id := range []string{oldReservation, overlapReservation} {
		if err := pool.QueryRow(ctx, `SELECT work_generation FROM admission_reservations WHERE tenant_id=$1 AND reservation_id=$2`,
			tenant, id).Scan(&generation); err != nil || generation != 1 {
			t.Fatalf("backfilled reservation %s generation = %d, want 1: %v", id, generation, err)
		}
	}
	legacyReplica := uuid.NewString()
	exec(`INSERT INTO admission_reservations
		(tenant_id,reservation_id,work_id,idempotency_key,queue,resource,units,fence_token,owner,status,expires_at)
		VALUES ($1,$2,$3,$4,'test','model_run',1,1,'old-binary','ACTIVE',$5)`,
		tenant, legacyReplica, newer.ID, "stage:"+newer.ID+":g1:diagnose:tenant", start.Add(time.Hour))
	if err := pool.QueryRow(ctx, `SELECT work_generation FROM admission_reservations WHERE tenant_id=$1 AND reservation_id=$2`,
		tenant, legacyReplica).Scan(&generation); err != nil || generation != 1 {
		t.Fatalf("old replica reservation generation = %d, want 1: %v", generation, err)
	}
	for _, check := range []struct {
		id         string
		generation int
		revoked    bool
	}{{parent.ID, 1, true}, {parent.ID, 2, false}, {older.ID, 1, true}, {newer.ID, 1, false}} {
		got, err := store.WorkGenerationRevoked(ctx, tenant, check.id, check.generation)
		if err != nil || got != check.revoked {
			t.Fatalf("revocation %s generation %d = %t, want %t: %v", check.id, check.generation, got, check.revoked, err)
		}
	}
}
