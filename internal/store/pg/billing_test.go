package pg

import (
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"fmt"
	"testing"

	"github.com/google/uuid"

	"go-sre-harness/internal/billing"
	gw "go-sre-harness/internal/gateway"
)

func TestSignedModelBillingPostgres(t *testing.T) {
	admin, app, _ := pgTestStores(t)
	tenant := "invoice-" + uuid.NewString()
	ctx := WithTenant(t.Context(), tenant)
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	unknown := func() gw.Reservation {
		sc := budgetScope(t, admin, tenant)
		db := &reserveProbe{Store: app}
		provider := &countedProvider{onSend: func(emit gw.Sink) error {
			emit(gw.Event{Type: gw.EvStarted, ProviderRequestID: "receipt"})
			return errors.New("disconnected")
		}}
		if _, err := budgetGateway(db, provider).Generate(ctx, sc, gw.Request{ModelAlias: "m", MaxOutputTokens: 100}, nil); err == nil || provider.calls != 1 {
			t.Fatalf("calls=%d err=%v", provider.calls, err)
		}
		return db.held
	}
	statement := func(r gw.Reservation, receipt, price string, revision, micros int) billing.Statement {
		csv := fmt.Sprintf("format,tenant_id,provider_id,attempt_id,request_digest,provider_request_id,price_rev,revision,currency,status,actual_micros\nharness-billing-v1,%s,counted,%s,%s,%s,%s,%d,USD,CONFIRMED,%d\n", tenant, r.Attempt.ID, r.RequestDigest, receipt, price, revision, micros)
		s, err := billing.Verify([]byte(csv), ed25519.Sign(key, []byte(csv)), pub, tenant, "counted")
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	check := func(held, spent, revisions int) {
		t.Helper()
		var h, s, n int
		err := admin.pool.QueryRow(ctx, `SELECT held_micros,spent_micros,(SELECT count(*) FROM model_usage_ledger WHERE tenant_id=$1) FROM model_budget_day WHERE tenant_id=$1`, tenant).Scan(&h, &s, &n)
		if err != nil || h != held || s != spent || n != revisions {
			t.Fatalf("held=%d spent=%d revisions=%d err=%v", h, s, n, err)
		}
	}
	r := unknown()
	if rows, err := app.ReadBillingAttempts(WithTenant(ctx, "other"), tenant, []string{r.Attempt.ID}); err == nil && len(rows) != 0 {
		t.Fatal("tenant leak")
	}
	s := statement(r, "receipt", "v1", 3, 73)
	for _, bad := range []billing.Statement{statement(r, "other", "v1", 3, 73), statement(r, "receipt", "v9", 3, 73), statement(r, "receipt", "v1", 4, 73)} {
		if _, err := bad.Apply(ctx, app); err == nil {
			t.Fatal("invalid receipt accepted")
		}
	}
	check(900, 0, 2)
	results := make(chan error, 8)
	for range cap(results) {
		go func() { _, err := s.Apply(ctx, app); results <- err }()
	}
	for range cap(results) {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	check(0, 73, 3)
	if _, err := statement(r, "receipt", "v1", 3, 74).Apply(ctx, app); err == nil {
		t.Fatal("conflicting revision")
	}
	if _, err := statement(r, "receipt", "v1", 4, 88).Apply(ctx, app); err != nil {
		t.Fatal(err)
	}
	check(0, 88, 4)
	other := unknown()
	if _, err := statement(other, "receipt", "v1", 3, 80).Apply(ctx, app); err == nil {
		t.Fatal("reused supplier receipt across attempts")
	}
	check(900, 88, 6)
}
