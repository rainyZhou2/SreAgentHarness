package pg

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	gw "go-sre-harness/internal/gateway"
)

type interruptedModel struct {
	*Store
	sent    bool
	attempt gw.AttemptRecord
}

func (s *interruptedModel) ClaimModelSend(ctx context.Context, sc gw.Scope, a gw.AttemptRecord) error {
	s.attempt = a
	if s.sent {
		return s.Store.ClaimModelSend(ctx, sc, a)
	}
	return errors.New("worker stopped before claim")
}
func (*interruptedModel) RecordModelOutcome(context.Context, gw.Scope, gw.ModelOutcome) error {
	return errors.New("worker stopped before receipt")
}
func (*interruptedModel) FinishModelRequest(context.Context, gw.Scope, gw.RequestResult) error {
	return errors.New("worker stopped")
}

func TestExpiredModelLease(t *testing.T) {
	admin, app, _ := pgTestStores(t)
	for _, sent := range []bool{false, true} {
		sc := budgetScope(t, admin, "lost-"+uuid.NewString())
		ctx := WithTenant(t.Context(), sc.TenantID)
		interrupted := &interruptedModel{Store: app, sent: sent}
		p := &countedProvider{}
		_, err := budgetGateway(interrupted, p).Generate(ctx, sc, gw.Request{ModelAlias: "m", MaxOutputTokens: 100}, nil)
		if err == nil || interrupted.attempt.ID == "" || sent != (p.calls == 1) {
			t.Fatalf("missing cut %v %d %v", sent, p.calls, err)
		}
		if _, err = admin.pool.Exec(ctx, `UPDATE agent_runs SET lease_until=now()-interval '1 second' WHERE id=$1`, sc.RunID); err != nil {
			t.Fatal(err)
		}
		if _, err = app.RecoverExpiredLeases(ctx, 10); err != nil {
			t.Fatal(err)
		}
		var status, state string
		var held int64
		if err := admin.pool.QueryRow(ctx, `SELECT r.status,h.state,b.held_micros FROM agent_runs r JOIN model_budget_hold h ON h.run_id=r.id JOIN model_budget_run b ON b.run_id=r.id WHERE r.id=$1`, sc.RunID).Scan(&status, &state, &held); err != nil {
			t.Fatal(err)
		}
		if sent && (status != "NEEDS_HUMAN" || held != 900 || state != "SENDING") || !sent && (status != "QUEUED" || held != 0 || state != "RELEASED") {
			t.Errorf("sent %v status %s state %s held %d", sent, status, state, held)
		}
		if err := app.ClaimModelSend(ctx, sc, interrupted.attempt); err == nil {
			t.Error("old worker acquired send right")
		}
	}
}
