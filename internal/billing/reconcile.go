package billing

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	gw "go-sre-harness/internal/gateway"
)

type EntryError struct {
	index int
	stage string
	cause error
}

func (e *EntryError) Error() string {
	return fmt.Sprintf("billing entry %d failed during %s", e.index, e.stage)
}

func (e *EntryError) Unwrap() error { return e.cause }

type Attempt struct {
	RunID, RequestID, Provider, ProviderRequestID, Price, Digest string
	UsageID                                                      string
	UsageState                                                   gw.UsageState
	Usage                                                        *gw.Usage
	Hold                                                         gw.BudgetHold
}

type Ledger interface {
	ReadBillingAttempts(context.Context, string, []string) (map[string]Attempt, error)
	RecordModelOutcome(context.Context, gw.Scope, gw.ModelOutcome) error
}

func (s Statement) outcome(c charge, a Attempt) (gw.ModelOutcome, error) {
	if a.RunID == "" || a.RequestID == "" || a.UsageID == "" || a.Provider != s.provider || a.Digest != c.digest || a.Price != c.price || a.ProviderRequestID != "" && a.ProviderRequestID != c.receipt {
		return gw.ModelOutcome{}, errors.New("billing identity mismatch")
	}
	// First reconciliation claims this supplier receipt across files and attempts
	// via the existing usage primary key. Corrections append distinct revisions.
	sum := sha256.Sum256([]byte("harness-billing-v1\x00" + s.tenant + "\x00" + s.provider + "\x00" + c.receipt))
	id := uuid.UUID(sum[:16])
	id[6], id[8] = id[6]&0x0f|0x80, id[8]&0x3f|0x80
	if a.UsageState == gw.UsageReconciled {
		id = uuid.New()
	}
	u := gw.UsageRecord{ID: id.String(), AttemptID: c.attempt, State: gw.UsageReconciled, Revision: c.revision, SupersedesID: a.UsageID, PricingVersion: c.price, CostMicros: c.micros}
	if a.UsageState == gw.UsageReported || a.UsageState == gw.UsageReconciled {
		u.Usage = a.Usage
	}
	o := gw.ModelOutcome{Usage: u, Result: gw.AttemptResult{ID: c.attempt, ModelRequestID: a.RequestID, ProviderRequestID: c.receipt, CostMicros: c.micros}, Delivery: gw.Accepted}
	_, err := a.Hold.Next(o)
	return o, err
}

func (s Statement) Apply(ctx context.Context, ledger Ledger) (int, error) {
	if len(s.rows) == 0 || ledger == nil {
		return 0, errors.New("missing verified statement or ledger")
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	ids := make([]string, len(s.rows))
	for i, c := range s.rows {
		ids[i] = c.attempt
	}
	lookup, stop := context.WithTimeout(ctx, 5*time.Second)
	attempts, err := ledger.ReadBillingAttempts(lookup, s.tenant, ids)
	stop()
	if err != nil {
		return 0, fmt.Errorf("read billing attempts: %w", err)
	}
	outcomes := make([]gw.ModelOutcome, len(ids))
	for i, c := range s.rows {
		outcomes[i], err = s.outcome(c, attempts[c.attempt])
		if err != nil {
			return 0, &EntryError{i + 1, "identity or revision validation", err}
		}
	}
	for i, o := range outcomes {
		if err := ctx.Err(); err != nil {
			return i, err
		}
		sc := gw.Scope{TenantID: s.tenant, RunID: attempts[o.Result.ID].RunID}
		tx, stop := context.WithTimeout(ctx, 10*time.Second)
		err = ledger.RecordModelOutcome(tx, sc, o)
		stop()
		if err != nil {
			return i, &EntryError{i + 1, "settlement", err}
		}
	}
	return len(outcomes), nil
}
