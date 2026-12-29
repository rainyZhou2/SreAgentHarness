package billing

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"

	gw "go-sre-harness/internal/gateway"
)

const header = "format,tenant_id,provider_id,attempt_id,request_digest,provider_request_id,price_rev,revision,currency,status,actual_micros\n"

func TestVerifyBoundStatement(t *testing.T) {
	pub, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	attempt := uuid.NewString()
	line := "harness-billing-v1,t,p," + attempt + "," + strings.Repeat("a", 64) + ",req,v1,3,USD,CONFIRMED,101\n"
	verify := func(raw string, ok bool) {
		t.Helper()
		body := []byte(raw)
		_, err := Verify(body, ed25519.Sign(private, body), pub, "t", "p")
		if (err == nil) != ok {
			t.Fatalf("got err %v, want accepted %v", err, ok)
		}
	}
	verify(header+line, true)
	verify(header, false)
	verify(header+line+line, false)
	verify(header+line+strings.Replace(line, attempt, uuid.NewString(), 1), false)
	verify(header+line+strings.Replace(line, "req", "other", 1), false)
	for _, pair := range [][2]string{{",t,", ",other,"}, {",p,", ",out,"}, {"req", ""}, {"v1,3", "v1,1"}, {"v1,3", "unknown,3"}, {"USD", "GBP"}, {"CONFIRMED", "UNKNOWN"}, {"101\n", "0\n"}, {"101\n", "-1\n"}, {"101\n", "9223372036854775808\n"}, {attempt, "invalid"}, {strings.Repeat("a", 64), "a"}} {
		verify(header+strings.Replace(line, pair[0], pair[1], 1), false)
	}
	body := []byte(header + line)
	if _, err := Verify(body, ed25519.Sign(private, bytes.TrimSpace(body)), pub, "t", "p"); err == nil {
		t.Fatal("modified bytes accepted")
	}
	if _, err := Verify(body, []byte{}, nil, "t", "p"); err == nil {
		t.Fatal("bad verification key")
	}
	verify(strings.Repeat("x", MaxBytes+1), false)
}

type ledger struct {
	attempts map[string]Attempt
	outcomes []gw.ModelOutcome
}

func (l *ledger) ReadBillingAttempts(context.Context, string, []string) (map[string]Attempt, error) {
	return l.attempts, nil
}
func (l *ledger) RecordModelOutcome(_ context.Context, _ gw.Scope, o gw.ModelOutcome) error {
	l.outcomes = append(l.outcomes, o)
	if len(l.outcomes) == 2 {
		return errors.New("secret")
	}
	return nil
}

func TestStatementValidatesAllBeforeSettlement(t *testing.T) {
	pub, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	digest := strings.Repeat("a", 64)
	first, second := uuid.NewString(), uuid.NewString()
	line := func(attempt, receipt string) string {
		return "harness-billing-v1,t,p," + attempt + "," + digest + "," + receipt + ",v1,3,USD,CONFIRMED,101\n"
	}
	body := []byte(header + line(first, "r1") + line(second, "r2"))
	statement, err := Verify(body, ed25519.Sign(private, body), pub, "t", "p")
	if err != nil {
		t.Fatal(err)
	}
	row := Attempt{RunID: uuid.NewString(), RequestID: uuid.NewString(), Provider: "p", Price: "v1", Digest: digest, UsageID: uuid.NewString(), UsageState: gw.UsageReported, Usage: &gw.Usage{InputTokens: 124}, Hold: gw.BudgetHold{State: gw.Settled, Revision: 2, Actual: 100, Upper: 150}}
	l := &ledger{attempts: map[string]Attempt{first: row}}
	if _, err := statement.Apply(t.Context(), l); err == nil || len(l.outcomes) != 0 {
		t.Fatal("partial settlement before validating")
	}
	row.ProviderRequestID = "r2"
	l.attempts[second] = row
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := statement.Apply(ctx, l); !errors.Is(err, context.Canceled) || len(l.outcomes) != 0 {
		t.Fatal("cancel ignored")
	}
	if n, err := statement.Apply(t.Context(), l); err == nil || n != 1 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	if u := l.outcomes[0].Usage; u.Usage == nil || u.Usage.InputTokens != 124 || u.CostMicros != 101 || u.SupersedesID != row.UsageID {
		t.Fatalf("lost provenance: %+v", u)
	}
}
