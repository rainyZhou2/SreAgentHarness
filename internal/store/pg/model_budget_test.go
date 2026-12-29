package pg

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	gw "go-sre-harness/internal/gateway"
)

func budgetScope(t *testing.T, s *Store, tenant string) gw.Scope {
	t.Helper()
	l := seedLeasedToolRun(t, s, tenant, "PREPARED")
	snap := uuid.NewString()
	if _, err := s.pool.Exec(t.Context(), `INSERT INTO context_snapshots (id,tenant_id,run_id,step_id,profile_id,profile_version,refs) VALUES ($1,$2,$3,$4,'p',3,'{}')`, snap, tenant, l.RunID, l.StepID); err != nil {
		t.Fatal(err)
	}
	return gw.Scope{TenantID: tenant, RunID: l.RunID, StepID: l.StepID, StepAttemptID: l.AttemptID, FenceToken: l.FenceToken, WorkerID: l.WorkerID, ContextSnapshotID: snap}
}

type countedProvider struct {
	calls  int
	onSend func(gw.Sink) error
}

func (*countedProvider) ID() string { return "counted" }
func (p *countedProvider) Stream(_ context.Context, _ gw.Endpoint, _ gw.Request, emit gw.Sink) error {
	p.calls++
	if p.onSend != nil {
		return p.onSend(emit)
	}
	emit(gw.Event{Type: gw.EvCompleted, Usage: &gw.Usage{InputTokens: 50, OutputTokens: 5}})
	return nil
}

func budgetGateway(s gw.Ledger, p gw.Provider) *gw.Gateway {
	route := gw.RoutePolicy{ID: "p", Version: 1, Aliases: map[string][]string{"m": {"e"}}, Endpoints: []gw.Endpoint{{ID: "e", ProviderID: "counted", ModelID: "m", Pricing: gw.Pricing{Version: "v1", InputPerMTok: 1, OutputPerMTok: 1}, ContextWindow: 800, MaxOutput: 100}}}
	return gw.New(route, s, gw.NewMemArtifacts(), gw.Admission{DailyBudgetMicros: 1000}, nil, p)
}

func TestModelBudgetPostgresDuplicateSend(t *testing.T) {
	admin, app, _ := pgTestStores(t)
	sc := budgetScope(t, admin, "t-"+uuid.NewString())
	p := &countedProvider{}
	for i := range 2 {
		_, err := budgetGateway(app, p).Generate(WithTenant(t.Context(), sc.TenantID), sc, gw.Request{ModelAlias: "m", MaxOutputTokens: 100}, nil)
		if i == 0 && err != nil {
			t.Fatal(err)
		}
	}
	if p.calls != 1 {
		t.Fatalf("sent %d times for the same step", p.calls)
	}
}

const childScope = "HARNESS_TEST_BUDGET_CHILD_SCOPE"

func TestModelBudgetPostgresProcesses(t *testing.T) {
	if raw := os.Getenv(childScope); raw != "" {
		runBudgetChild(t, raw)
		return
	}
	admin, app, _ := pgTestStores(t)
	for _, n := range []int{2, 8, 32} {
		t.Run(fmt.Sprintf("%d", n), func(t *testing.T) {
			tenant := "budget-" + uuid.NewString()
			ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
			defer cancel()
			type child struct {
				cmd    *exec.Cmd
				stdout *bufio.Reader
				stderr bytes.Buffer
				stdin  io.WriteCloser
			}
			children := make([]child, n)
			for i := range children {
				sc := budgetScope(t, admin, tenant)
				raw, err := json.Marshal(sc)
				if err != nil {
					t.Fatal(err)
				}
				c := &children[i]
				c.cmd = exec.CommandContext(ctx, os.Args[0], "-test.run=^TestModelBudgetPostgresProcesses$")
				c.cmd.Env = append(os.Environ(), childScope+"="+string(raw), "GOMAXPROCS=1")
				c.cmd.Stderr = &c.stderr
				out, err := c.cmd.StdoutPipe()
				if err != nil {
					t.Fatal(err)
				}
				c.stdout = bufio.NewReader(out)
				if c.stdin, err = c.cmd.StdinPipe(); err != nil {
					t.Fatal(err)
				}
				if err = c.cmd.Start(); err != nil {
					t.Fatal(err)
				}
			}
			for i := range children {
				line, err := children[i].stdout.ReadString('\n')
				if err != nil || line != "ready\n" {
					t.Fatalf("child %d not ready, output=%s error=%v", i, line, err)
				}
			}
			for i := range children {
				if err := children[i].stdin.Close(); err != nil {
					t.Fatal(err)
				}
			}
			sends := 0
			for i := range children {
				c := &children[i]
				output, err := io.ReadAll(c.stdout)
				if err != nil {
					t.Fatal(err)
				}
				if err = c.cmd.Wait(); err != nil {
					t.Fatalf("child %d failed: %v %s %s", i, err, output, c.stderr.String())
				}
				sends += strings.Count(string(output), "provider-called")
			}
			if sends != 1 {
				t.Fatalf("%d calls under one available reservation", sends)
			}
			var held, spent, unknown, attempts int
			if err := admin.pool.QueryRow(ctx, `SELECT held_micros,spent_micros,
    (SELECT count(*) FROM model_budget_hold WHERE tenant_id=$1 AND state='UNKNOWN' AND next_check_at IS NOT NULL),
    (SELECT count(*) FROM model_request_attempts WHERE tenant_id=$1)
    FROM model_budget_day WHERE tenant_id=$1`, tenant).Scan(&held, &spent, &unknown, &attempts); err != nil {
				t.Fatal(err)
			}
			if held != 900 || spent != 0 || unknown != 1 || attempts != 1 {
				t.Fatalf("held=%d spent=%d unknown=%d attempts=%d", held, spent, unknown, attempts)
			}
			for _, table := range []string{"model_budget_day", "model_budget_run", "model_budget_hold"} {
				var count int
				if err := app.pool.QueryRow(WithTenant(ctx, "other"), "SELECT count(*) FROM "+table+" WHERE tenant_id=$1", tenant).Scan(&count); err != nil || count != 0 {
					t.Fatalf("RLS on %s: count=%d err=%v", table, count, err)
				}
			}
		})
	}
}

func runBudgetChild(t *testing.T, raw string) {
	var sc gw.Scope
	if err := json.Unmarshal([]byte(raw), &sc); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	ctx = WithTenant(ctx, sc.TenantID)
	cfg, err := pgxpool.ParseConfig(os.Getenv("HARNESS_PG_TEST_URL"))
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = 1
	cfg.AfterConnect = func(ctx context.Context, c *pgx.Conn) error {
		_, err := c.Exec(ctx, "SET ROLE harness_app")
		return err
	}
	ConfigureRLS(cfg)
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if err = pool.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	provider := &countedProvider{onSend: func(emit gw.Sink) error {
		fmt.Println("provider-called")
		var count int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM model_budget_hold h JOIN model_usage_ledger u
    ON h.tenant_id=u.tenant_id AND h.attempt_id=u.model_attempt_id WHERE h.tenant_id=$1 AND h.run_id=$2
    AND h.state='SENDING' AND u.usage_state='ESTIMATED' AND u.estimated_cost_micros=h.upper_micros`, sc.TenantID, sc.RunID).Scan(&count); err != nil || count != 1 {
			t.Fatalf("unmetered provider call: %d %v", count, err)
		}
		emit(gw.Event{Type: gw.EvStarted, ProviderRequestID: "receipt"})
		emit(gw.Event{Type: gw.EvUsage, Usage: &gw.Usage{InputTokens: 5}})
		return errors.New("stream interrupted")
	}}
	fmt.Println("ready")
	if _, err = io.Copy(io.Discard, os.Stdin); err != nil {
		t.Fatal(err)
	}
	_, err = budgetGateway(New(pool, Config{}), provider).Generate(ctx, sc, gw.Request{ModelAlias: "m", MaxOutputTokens: 100}, nil)
	ge, ok := gw.AsError(err)
	if !ok || (ge.Code != gw.ErrBudgetExceeded && ge.Code != gw.ErrStreamInterrupted) {
		t.Fatalf("unexpected budget result: %v", err)
	}
}

type reserveProbe struct {
	*Store
	held   gw.Reservation
	inject func(*gw.Reservation)
}

func (p *reserveProbe) ReserveModelAttempt(ctx context.Context, sc gw.Scope, r gw.Reservation) error {
	if p.inject != nil {
		p.inject(&r)
	}
	p.held = r
	return p.Store.ReserveModelAttempt(ctx, sc, r)
}

func TestModelBudgetPostgresRollbackAndLateReceipt(t *testing.T) {
	admin, app, _ := pgTestStores(t)
	sc := budgetScope(t, admin, "billing-"+uuid.NewString())
	ctx := WithTenant(t.Context(), sc.TenantID)
	db := &reserveProbe{Store: app, inject: func(r *gw.Reservation) { r.Estimate.ID = "invalid-uuid" }}
	p := &countedProvider{onSend: func(emit gw.Sink) error {
		emit(gw.Event{Type: gw.EvStarted, ProviderRequestID: "invoice"})
		return errors.New("disconnected")
	}}
	send := func() error {
		_, err := budgetGateway(db, p).Generate(ctx, sc, gw.Request{ModelAlias: "m", MaxOutputTokens: 100}, nil)
		return err
	}
	if err := send(); err == nil || p.calls != 0 {
		t.Fatalf("estimate failed but calls=%d err=%v", p.calls, err)
	}
	for _, table := range []string{"model_budget_day", "model_budget_run", "model_budget_hold", "model_request_attempts", "model_usage_ledger"} {
		var n int
		if err := admin.pool.QueryRow(ctx, "SELECT count(*) FROM "+table+" WHERE tenant_id=$1", sc.TenantID).Scan(&n); err != nil || n != 0 {
			t.Fatalf("failed reservation left partial state in %s: count=%d err=%v", table, n, err)
		}
	}
	db.inject = nil
	if ge, ok := gw.AsError(send()); !ok || ge.Code != gw.ErrStreamInterrupted || p.calls != 1 {
		t.Fatalf("expected uncertain bill: %v", ge)
	}
	a := db.held.Attempt
	if err := app.ClaimModelSend(ctx, sc, a); err == nil {
		t.Fatal("second send claim succeeded")
	}
	for _, q := range []string{
		`INSERT INTO model_budget_day(tenant_id,bill_day,policy_rev,limit_micros,held_micros)
    SELECT tenant_id,bill_day-1,policy_rev,limit_micros,held_micros FROM model_budget_day WHERE tenant_id=$1`,
		`UPDATE model_budget_hold SET bill_day=bill_day-1 WHERE tenant_id=$1`,
		`UPDATE model_budget_day SET held_micros=0 WHERE tenant_id=$1 AND bill_day=(now() AT TIME ZONE 'UTC')::date`,
	} {
		if _, err := admin.pool.Exec(ctx, q, sc.TenantID); err != nil {
			t.Fatal(err)
		}
	}
	sc.Ordinal++
	if ge, ok := gw.AsError(send()); !ok || ge.Code != gw.ErrBudgetExceeded || p.calls != 1 {
		t.Fatalf("prior day risk ignored: %v", ge)
	}
	expireLease(t, admin, sc.RunID)
	invoice := gw.ModelOutcome{Delivery: gw.Accepted, Result: gw.AttemptResult{ID: a.ID, ModelRequestID: a.ModelRequestID, ProviderRequestID: "invoice", CostMicros: 73},
		Usage: gw.UsageRecord{ID: uuid.NewString(), AttemptID: a.ID, State: gw.UsageReconciled, Revision: 3, PricingVersion: "v1", CostMicros: 73}}
	for range 2 {
		invoice.Usage.ID = uuid.NewString()
		if err := app.RecordModelOutcome(ctx, sc, invoice); err != nil {
			t.Fatal(err)
		}
	}
	invoice.Usage.CostMicros, invoice.Result.CostMicros = 1010, 1010
	if err := app.RecordModelOutcome(ctx, sc, invoice); err == nil {
		t.Fatal("conflicting duplicate invoice accepted")
	}
	invoice.Usage.Revision = 4
	invoice.Usage.ID = uuid.NewString()
	if err := app.RecordModelOutcome(ctx, sc, invoice); err != nil {
		t.Fatal(err)
	}
	var runCost, previous, current, held, revisions int
	var frozen bool
	if err := admin.pool.QueryRow(ctx, `SELECT r.spent_micros,d.spent_micros,d.held_micros+r.held_micros,d.frozen,
  (SELECT spent_micros FROM model_budget_day WHERE tenant_id=$1 AND bill_day=(now() AT TIME ZONE 'UTC')::date),
  (SELECT count(*) FROM model_usage_ledger WHERE tenant_id=$1)
  FROM model_budget_day d JOIN model_budget_run r USING(tenant_id)
  WHERE d.tenant_id=$1 AND d.bill_day<(now() AT TIME ZONE 'UTC')::date`, sc.TenantID).Scan(&runCost, &previous, &held, &frozen, &current, &revisions); err != nil {
		t.Fatal(err)
	}
	if runCost != 1010 || previous != 1010 || current != 0 || held != 0 || !frozen || revisions != 4 {
		t.Fatalf("run=%d prior=%d current=%d held=%d frozen=%v revisions=%d", runCost, previous, current, held, frozen, revisions)
	}
	summary, err := app.RunCost(ctx, sc.TenantID, sc.RunID)
	if err != nil || summary.CostMicros != 1010 || summary.UnknownUsage != 0 || summary.Attempts != 1 {
		t.Fatal(summary, err)
	}
}

func TestModelBudgetPostgresOpeningBalances(t *testing.T) {
	admin, app, _ := pgTestStores(t)
	sc := budgetScope(t, admin, "opening-"+uuid.NewString())
	ctx := WithTenant(t.Context(), sc.TenantID)
	reqID, attID := uuid.NewString(), uuid.NewString()
	if err := app.CreateModelRequest(ctx, sc, gw.RequestRecord{ID: reqID, ModelAlias: "m", MaxOutputTokens: 100}); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.pool.Exec(ctx, `INSERT INTO model_request_attempts(id,tenant_id,model_request_id,attempt_no,provider_id,endpoint_id,resolved_model_id,resolved_model_version,status)
 VALUES ($1,$2,$3,1,'counted','e','m','v1','SUCCEEDED')`, attID, sc.TenantID, reqID); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.pool.Exec(ctx, `INSERT INTO model_usage_ledger(id,tenant_id,model_attempt_id,usage_state,revision,pricing_version,estimated_cost_micros)
 VALUES ($1,$2,$3,'ESTIMATED',1,'v1',900),($4,$2,$3,'REPORTED',2,'v1',100)`, uuid.NewString(), sc.TenantID, attID, uuid.NewString()); err != nil {
		t.Fatal(err)
	}
	p := &countedProvider{}
	for i := range 2 {
		sc.Ordinal = i
		_, err := budgetGateway(app, p).Generate(ctx, sc, gw.Request{ModelAlias: "m", MaxOutputTokens: 100}, nil)
		if (i == 0 && err != nil) || (i == 1 && err == nil) {
			t.Fatalf("call %d err=%v", i, err)
		}
	}
	var opening, spent, held int
	if err := app.pool.QueryRow(ctx, `SELECT opening_micros,spent_micros,held_micros FROM model_budget_day WHERE tenant_id=$1`, sc.TenantID).Scan(&opening, &spent, &held); err != nil || opening != 100 || spent != 155 || held != 0 || p.calls != 1 {
		t.Fatal(opening, spent, held, p.calls, err)
	}
}

func TestModelBudgetPostgresRetryAndRunLimit(t *testing.T) {
	admin, app, _ := pgTestStores(t)
	sc := budgetScope(t, admin, "retry-"+uuid.NewString())
	ctx := WithTenant(t.Context(), sc.TenantID)
	sc.RunBudgetMicros = 920
	p := &countedProvider{onSend: func(gw.Sink) error { return &gw.Error{Code: gw.ErrRateLimited, Delivery: gw.RejectedNoCharge} }}
	send := func() error {
		_, err := budgetGateway(app, p).Generate(ctx, sc, gw.Request{ModelAlias: "m", MaxOutputTokens: 100}, nil)
		return err
	}
	if ge, ok := gw.AsError(send()); !ok || !ge.Retryable() {
		t.Fatalf("expected no-charge retry, got %v", ge)
	}
	p.onSend = nil
	if err := send(); err != nil {
		t.Fatal(err)
	}
	if ge, ok := gw.AsError(send()); !ok || ge.Code != gw.ErrDuplicateAttempt {
		t.Fatalf("duplicate claim: %v", ge)
	}
	sc.Ordinal++
	if ge, ok := gw.AsError(send()); !ok || ge.Code != gw.ErrBudgetExceeded || p.calls != 2 {
		t.Fatalf("run cap bypassed: %d, %v", p.calls, ge)
	}
	var states []string
	if err := admin.pool.QueryRow(ctx, `SELECT array_agg(state ORDER BY attempt_no) FROM model_budget_hold WHERE tenant_id=$1`, sc.TenantID).Scan(&states); err != nil || strings.Join(states, ",") != "RELEASED,SETTLED" {
		t.Fatal(states, err)
	}
}
