package pg

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	gw "go-sre-harness/internal/gateway"
)

func TestProviderCapacityAcrossTenants(t *testing.T) {
	admin, app, _ := pgTestStores(t)
	ctx := t.Context()
	provider := "counted"
	if _, err := admin.pool.Exec(ctx, `INSERT INTO model_provider_limits(provider_id,rpm,tpm,critical_rpm,critical_tpm)
 VALUES ($1,3,2700,1,900)`, provider); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if _, err := admin.pool.Exec(ctx, `DELETE FROM model_provider_limits WHERE provider_id=$1`, provider); err != nil {
			t.Error(err)
		}
	})
	const count = 8
	var scopes [count]gw.Scope
	var providers [count]countedProvider
	var failures [count]error
	for i := range scopes {
		scopes[i] = budgetScope(t, admin, "capacity-"+uuid.NewString())
		scopes[i].Priority = 999
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i, sc := range scopes {
		wg.Go(func() {
			<-start
			_, failures[i] = budgetGateway(app, &providers[i]).Generate(WithTenant(ctx, sc.TenantID), sc, gw.Request{ModelAlias: "m", MaxOutputTokens: 100}, nil)
		})
	}
	close(start)
	wg.Wait()
	calls := 0
	for i, err := range failures {
		calls += providers[i].calls
		var ge *gw.Error
		if err != nil && (!errors.As(err, &ge) || ge.Code != gw.ErrRateLimited) {
			t.Fatal(err)
		}
		var held int64
		if err := admin.pool.QueryRow(ctx, `SELECT held_micros FROM model_budget_day WHERE tenant_id=$1`, scopes[i].TenantID).Scan(&held); err != nil || held != 0 {
			t.Fatalf("held: %d %v", held, err)
		}
	}
	if calls != 2 {
		t.Fatalf("regular calls %d", calls)
	}
	for i := range 2 {
		sc := budgetScope(t, admin, "urgent-"+uuid.NewString())
		if _, err := admin.pool.Exec(ctx, `WITH w AS (INSERT INTO agent_works(id,tenant_id,kind,status,title,goal,goal_hash,template,template_id,
    template_version,create_idempotency_key,create_request_hash,created_at,updated_at,queue)
    VALUES(gen_random_uuid(),$1,'incident','ACTIVE','incident','{}','digest','{}','task',1,'intent','hash',now(),now(),'critical-mitigation') RETURNING id)
   INSERT INTO work_run_links(tenant_id,work_id,run_id,role,phase,generation,created_at) SELECT $1,id,$2,'owner','investigate',1,now() FROM w`, sc.TenantID, sc.RunID); err != nil {
			t.Fatal(err)
		}
		p := &countedProvider{}
		_, err := budgetGateway(app, p).Generate(WithTenant(ctx, sc.TenantID), sc, gw.Request{ModelAlias: "m", MaxOutputTokens: 100}, nil)
		var ge *gw.Error
		if i == 0 && (p.calls != 1 || err != nil) || i == 1 && (p.calls != 0 || !errors.As(err, &ge) || ge.Code != gw.ErrRateLimited) {
			t.Fatalf("critical %d calls=%d %v", i, p.calls, err)
		}
	}
}
