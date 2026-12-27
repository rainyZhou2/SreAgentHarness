package migrations

import (
	"testing"
	"time"

	"github.com/google/uuid"

	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/store/cpsql/pgdriver"
	"go-sre-harness/internal/work"
)

func TestUpgradeRecoversCancelledGenerationAfterReopen(t *testing.T) {
	pool := previousDatabase(t, 52)
	ctx := t.Context()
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
	execSQL(t, pool, `UPDATE agent_works SET parent_work_id=$1, root_work_id=$1, depth=1 WHERE tenant_id=$2 AND id=$3`, parent.ID, tenant, older.ID)
	if _, err := store.ApplyWork(ctx, work.Mutation{TenantID: tenant, WorkID: parent.ID, ActorType: "user", Status: ptr(work.StatusCancelled)}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApplyWork(ctx, work.Mutation{TenantID: tenant, WorkID: parent.ID, ActorType: "user", Status: ptr(work.StatusActive), Generation: ptr(2), Command: &work.CommandRecord{Key: "reopen", RequestHash: "reopen", Type: work.CmdReopen}}); err != nil {
		t.Fatal(err)
	}
	execSQL(t, pool, `UPDATE agent_works SET parent_work_id=$1, root_work_id=$1, depth=1 WHERE tenant_id=$2 AND id=$3`, parent.ID, tenant, newer.ID)
	execSQL(t, pool, `INSERT INTO admission_budgets (tenant_id,queue,resource,capacity,reserved)
		VALUES ($1,'test','model_run',2,2)`, tenant)
	oldReservation := uuid.NewString()
	execSQL(t, pool, `INSERT INTO admission_reservations
		(tenant_id,reservation_id,work_id,work_generation,idempotency_key,queue,resource,units,fence_token,owner,status,expires_at)
		VALUES ($1,$2,$3,1,$4,'test','model_run',1,1,'test','ACTIVE',$5)`,
		tenant, oldReservation, older.ID, "stage:"+older.ID+":g1:diagnose:tenant", start.Add(time.Hour))
	overlapReservation := uuid.NewString()
	execSQL(t, pool, `INSERT INTO admission_reservations
		(tenant_id,reservation_id,work_id,work_generation,idempotency_key,queue,resource,units,fence_token,owner,status,expires_at)
		VALUES ($1,$2,$3,1,$4,'test','model_run',1,1,'worker','ACTIVE',$5)`,
		tenant, overlapReservation, newer.ID, "stage:"+newer.ID+":g1:diagnose:queue", start.Add(time.Hour))
	if err := AdoptBaseline(ctx, pool); err != nil {
		t.Fatal(err)
	}
	var generation int
	for _, id := range []string{oldReservation, overlapReservation} {
		if err := pool.QueryRow(ctx, `SELECT work_generation FROM admission_reservations WHERE tenant_id=$1 AND reservation_id=$2`,
			tenant, id).Scan(&generation); err != nil || generation != 1 {
			t.Fatalf("retained reservation %s generation = %d, want 1: %v", id, generation, err)
		}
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
