package localstore

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"go-sre-harness/internal/domain"
	gw "go-sre-harness/internal/gateway"
)

type meterProvider struct{ calls int }

func (*meterProvider) ID() string { return "meter" }
func (p *meterProvider) Stream(_ context.Context, _ gw.Endpoint, _ gw.Request, emit gw.Sink) error {
	p.calls++
	emit(gw.Event{Type: gw.EvStarted, ProviderRequestID: "bill"})
	emit(gw.Event{Type: gw.EvUsage, Usage: &gw.Usage{InputTokens: 5}})
	return errors.New("interrupted")
}

func TestLocalModelBudgetRollbackAndRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "meter.db")
	ctx := t.Context()
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if s != nil {
			s.Close()
		}
	}()
	r, _, err := s.CreateRun(ctx, domain.CreateRunRequest{TenantID: "t", GoalRef: "g", GoalHash: "h"})
	if err != nil {
		t.Fatal(err)
	}
	l, err := s.ClaimStep(ctx, r.ID, "worker", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	sc := gw.Scope{TenantID: l.TenantID, RunID: l.RunID, StepID: l.StepID, StepAttemptID: l.AttemptID, WorkerID: l.WorkerID, FenceToken: l.FenceToken, ContextSnapshotID: l.ContextSnapshotID}
	p := &meterProvider{}
	policy := gw.RoutePolicy{ID: "p", Version: 1, Aliases: map[string][]string{"m": {"e"}}, Endpoints: []gw.Endpoint{{ID: "e", ProviderID: "meter", ModelID: "m", Pricing: gw.Pricing{Version: "v1", InputPerMTok: 1, OutputPerMTok: 1}, ContextWindow: 800, MaxOutput: 100}}}
	send := func() error {
		g := gw.New(policy, s, gw.NewMemArtifacts(), gw.Admission{DailyBudgetMicros: 1000}, nil, p)
		_, err := g.Generate(ctx, sc, gw.Request{ModelAlias: "m", MaxOutputTokens: 100}, nil)
		return err
	}
	if _, err = s.db.ExecContext(ctx, `CREATE TRIGGER fail_meter BEFORE INSERT ON model_usage_ledger BEGIN SELECT RAISE(ABORT,'meter failure'); END`); err != nil {
		t.Fatal(err)
	}
	if err = send(); err == nil || p.calls != 0 {
		t.Fatalf("failed estimate sent calls=%d err=%v", p.calls, err)
	}
	if _, err = s.db.ExecContext(ctx, `DROP TRIGGER fail_meter`); err != nil {
		t.Fatal(err)
	}
	if err = send(); err == nil || p.calls != 1 {
		t.Fatalf("expected interrupted stream, calls=%d err=%v", p.calls, err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	sc.Ordinal++
	if ge, ok := gw.AsError(send()); !ok || ge.Code != gw.ErrBudgetExceeded || p.calls != 1 {
		t.Fatalf("pending hold lost calls=%d err=%v", p.calls, ge)
	}
	cost, err := s.RunCost(ctx, "t", r.ID)
	if err != nil || cost.CostMicros != 900 || cost.UnknownUsage != 1 || cost.Attempts != 1 {
		t.Fatal(cost, err)
	}
	var id, req string
	if err = s.db.QueryRowContext(ctx, `SELECT attempt_id,request_id FROM model_budget_hold WHERE state='UNKNOWN'`).Scan(&id, &req); err != nil {
		t.Fatal(err)
	}
	o := gw.ModelOutcome{Delivery: gw.Accepted, Result: gw.AttemptResult{ID: id, ModelRequestID: req, ProviderRequestID: "bill", CostMicros: 71}, Usage: gw.UsageRecord{ID: "invoice", AttemptID: id, State: gw.UsageReconciled, Revision: 3, PricingVersion: "v1", CostMicros: 71}}
	for range 2 {
		if err = s.RecordModelOutcome(ctx, sc, o); err != nil {
			t.Fatal(err)
		}
	}
	cost, err = s.RunCost(ctx, "t", r.ID)
	if err != nil || cost.CostMicros != 71 || cost.UnknownUsage != 0 {
		t.Fatal(cost, err)
	}
}
