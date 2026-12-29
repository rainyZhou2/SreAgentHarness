package app

import (
	"net/http/httptest"
	"testing"
	"time"

	"go-sre-harness/internal/api"
	"go-sre-harness/internal/auth"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/eventing"
	"go-sre-harness/internal/loadgen"
	"go-sre-harness/internal/obs"
	"go-sre-harness/internal/orchestration"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/store/cpsql/pgdriver"
	"go-sre-harness/internal/store/pg"
	"go-sre-harness/internal/workapi"
	"go-sre-harness/pkg/workclient"
)

func TestIndependentLoadClientAgainstTeamAPI(t *testing.T) {
	pool := singleWriterPool(t)
	ctx := t.Context()
	tenant, token, secret := cpkit.NewID(), cpkit.NewID(), cpkit.NewID()
	t.Setenv("LOAD_TEST_SOURCE_KEY", secret)
	roles := pg.New(pool, pg.Config{})
	if err := roles.BindRole(ctx, tenant, "load", auth.Operator, "admin"); err != nil {
		t.Fatal(err)
	}
	control := cpsql.OpenPostgres(pgdriver.Wrap(pool))
	defer control.Close()
	tokens, err := auth.NewStaticTokens([]auth.StaticToken{{SHA256: auth.HashToken(token), Tenant: tenant, Subject: "load"}})
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := orchestration.NewCatalog(nil)
	if err != nil {
		t.Fatal(err)
	}
	router, err := eventing.NewRouter(nil)
	if err != nil {
		t.Fatal(err)
	}
	srv := &api.Server{Auth: &auth.Chain{Authenticators: []auth.Authenticator{tokens}, Roles: roles}, Metrics: obs.NewMetrics()}
	in := &orchestration.Ingestor{Store: control, Router: router, Catalog: catalog, Sources: map[string]eventing.SourcePolicy{"probe": {SecretEnv: "LOAD_TEST_SOURCE_KEY", RequireSigned: true}}}
	srv.Extend(&workapi.API{Store: control, Service: &orchestration.Service{Store: control, Catalog: catalog}, Ingestor: in, RequireSourcePolicy: true})
	httpServer := httptest.NewServer(srv.Handler())
	defer httpServer.Close()
	c := loadgen.Config{Target: httpServer.URL, Run: cpkit.NewID(), Tenant: tenant, Source: "probe", Subject: "service://lab/pool", Type: "probe.observation", Repeat: 2, Rate: 20, Concurrency: 2, Duration: 100 * time.Millisecond, Timeout: 15 * time.Second}
	r, err := loadgen.RunSigned(ctx, c, token, secret, nil)
	if err != nil || r.Accepted != 2 || r.Duplicates != 1 || r.Verified != 2 {
		t.Fatalf("events %+v %v", r, err)
	}
	cli := workclient.New(httpServer.URL, token)
	w, err := cli.CreateWork(ctx, cpkit.NewID(), workclient.CreateWork{Kind: "incident", Goal: workclient.Goal{Intent: "mitigate", SubjectRefs: []string{"service://lab/pool"}}})
	if err != nil {
		t.Fatal(err)
	}
	c.Source, c.Type, c.Subject, c.Work = "", "", "", w.ID
	c.Repeat, c.ReconnectEvery = 1, 1
	r, err = loadgen.Run(ctx, c, token, nil)
	if err != nil || r.Verified != 2 {
		t.Fatalf("stream %+v %v", r, err)
	}
}
