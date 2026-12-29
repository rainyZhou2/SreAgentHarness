package migrations

import (
	"testing"
	"time"

	"github.com/google/uuid"

	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/store/cpsql/pgdriver"
)

func TestUpgradeRecoversCancelledGenerationAfterReopen(t *testing.T) {
	pool := previousDatabase(t, 52)
	ctx := t.Context()
	store := cpsql.OpenPostgres(pgdriver.Wrap(pool))
	t.Cleanup(func() { _ = store.Close() })
	tenant := uuid.NewString()
	start := time.Now().Add(-time.Hour).UTC()
	parent := legacyIncident(t, pool, tenant, "parent", start)
	older := legacyIncident(t, pool, tenant, "existing child", start.Add(time.Minute))
	newer := legacyIncident(t, pool, tenant, "new child", start.Add(4*time.Minute))
	execSQL(t, pool, `UPDATE agent_works SET parent_work_id=$1, root_work_id=$1, depth=1 WHERE tenant_id=$2 AND id=$3`, parent.ID, tenant, older.ID)
	execSQL(t, pool, `UPDATE agent_works SET status='CANCELLED', version=2 WHERE tenant_id=$1 AND id=$2`, tenant, parent.ID)
	execSQL(t, pool, `INSERT INTO work_revocations (tenant_id,work_id,generation,source_work_id,source_generation,created_at,next_attempt_at)
 SELECT tenant_id,id,generation,$2,1,$3,$3 FROM agent_works WHERE tenant_id=$1 AND (id=$2 OR parent_work_id=$2)`, tenant, parent.ID, start.Add(2*time.Minute))
	execSQL(t, pool, `UPDATE agent_works SET status='ACTIVE',generation=2,version=3 WHERE tenant_id=$1 AND id=$2`, tenant, parent.ID)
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
	reopened, err := store.GetWork(ctx, tenant, parent.ID)
	if err != nil || reopened.Generation != 2 || reopened.LeaseEpoch != 0 {
		t.Fatalf("reopened work lost generation or gained a claim: %+v (%v)", reopened, err)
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
