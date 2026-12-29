package gateway

import (
	"context"
	"errors"
	"math"
	"testing"
)

type billingProbe struct {
	calls int
	run   func(Sink) error
}

func (p *billingProbe) ID() string { return "provider" }
func (p *billingProbe) Stream(_ context.Context, _ Endpoint, _ Request, emit Sink) error {
	p.calls++
	return p.run(emit)
}

func pricedRoute() RoutePolicy {
	r := securityRoute()
	for i := range r.Endpoints {
		r.Endpoints[i].Pricing = Pricing{Version: "rate-1", InputPerMTok: 1, OutputPerMTok: 2}
	}
	return r
}

func TestUncertainDeliveryCannotReleaseOrFallback(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  func(Sink) error
	}{
		{"unclassified", func(Sink) error { return &Error{Code: ErrProviderUnavailable} }},
		{"half-stream", func(emit Sink) error {
			emit(Event{Type: EvStarted, ProviderRequestID: "receipt"})
			emit(Event{Type: EvUsage, Usage: &Usage{InputTokens: 1}})
			emit(Event{Type: EvToolCallComplete, ToolName: "write"})
			return errors.New("reset")
		}},
		{"timeout", func(Sink) error { return context.DeadlineExceeded }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &billingProbe{run: tc.run}
			ledger := NewMemLedger()
			g := New(pricedRoute(), ledger, NewMemArtifacts(), Admission{DailyBudgetMicros: 20000}, nil, p)
			var tools int
			_, err := g.Generate(t.Context(), Scope{TenantID: "t", RunID: "r", StepID: "s"}, Request{ModelAlias: "default", MaxOutputTokens: 256}, func(ev Event) {
				if ev.Type == EvToolCallComplete {
					tools++
				}
			})
			ge, ok := AsError(err)
			if !ok || ge.Fallbackable() || ge.Retryable() || p.calls != 1 || tools != 0 {
				t.Fatalf("err=%v calls=%d tools=%d", err, p.calls, tools)
			}
			if len(ledger.Usage) != 2 || ledger.Usage[1].State != UsageUnknown || ledger.Usage[1].CostMicros != ledger.Usage[0].CostMicros || ledger.Results[0].Status != "OUTCOME_UNKNOWN" {
				t.Fatalf("usage=%+v results=%+v", ledger.Usage, ledger.Results)
			}
		})
	}
}

func TestHardBudgetRejectsUnpricedAndOverflow(t *testing.T) {
	for _, rate := range []Pricing{{Version: "unknown"}, {Version: "self-hosted"}, {Version: "rate", InputPerMTok: math.MaxFloat64, OutputPerMTok: 1}, {Version: "rate", InputPerMTok: -1, OutputPerMTok: 1}} {
		p := &billingProbe{run: func(emit Sink) error { emit(Event{Type: EvCompleted}); return nil }}
		r := pricedRoute()
		r.Endpoints[0].Pricing = rate
		g := New(r, NewMemLedger(), NewMemArtifacts(), Admission{DailyBudgetMicros: 20000}, nil, p)
		_, err := g.Generate(t.Context(), Scope{TenantID: "t", RunID: "r", StepID: "s"}, Request{ModelAlias: "default", MaxOutputTokens: 256}, nil)
		if err == nil || p.calls != 0 {
			t.Fatalf("pricing=%+v err=%v calls=%d", rate, err, p.calls)
		}
	}
}

func TestUsageCostRoundsUp(t *testing.T) {
	if got := (Pricing{InputPerMTok: 0.1}).CostMicros(Usage{InputTokens: 1}); got != 1 {
		t.Fatal(got)
	}
}

type failedLedger struct {
	*MemLedger
	fail string
}

func (l *failedLedger) ClaimModelSend(ctx context.Context, sc Scope, a AttemptRecord) error {
	if l.fail == "fence" {
		return &Error{Code: ErrFenceLost}
	}
	if err := l.MemLedger.ClaimModelSend(ctx, sc, a); err != nil {
		return err
	}
	if l.fail == "ack" {
		return errors.New("lost send commit acknowledgement")
	}
	return nil
}

func (l *failedLedger) RecordModelOutcome(ctx context.Context, sc Scope, o ModelOutcome) error {
	if l.fail == "settle" {
		return errors.New("billing write failed")
	}
	return l.MemLedger.RecordModelOutcome(ctx, sc, o)
}
func (l *failedLedger) FinishModelRequest(ctx context.Context, sc Scope, r RequestResult) error {
	if l.fail == "finish" {
		return errors.New("request write failed")
	}
	return l.MemLedger.FinishModelRequest(ctx, sc, r)
}

func TestModelSendFailures(t *testing.T) {
	for _, tc := range []struct {
		fail  string
		state HoldState
		calls int
	}{{"fence", Released, 0}, {"ack", Sending, 0}, {"settle", Sending, 1}, {"finish", Settled, 1}} {
		t.Run(tc.fail, func(t *testing.T) {
			ledger := &failedLedger{MemLedger: NewMemLedger(), fail: tc.fail}
			p := &billingProbe{run: func(emit Sink) error {
				emit(Event{Type: EvToolCallComplete, ToolName: "write"})
				emit(Event{Type: EvCompleted, Usage: &Usage{InputTokens: 15, OutputTokens: 5}})
				return nil
			}}
			g := New(pricedRoute(), ledger, NewMemArtifacts(), Admission{DailyBudgetMicros: 20000}, nil, p)
			tools := 0
			_, err := g.Generate(t.Context(), Scope{TenantID: "t", RunID: "r", StepID: "s"}, Request{ModelAlias: "default", MaxOutputTokens: 256}, func(ev Event) {
				if ev.Type == EvToolCallComplete {
					tools++
				}
			})
			a := ledger.Attempts[0]
			h := ledger.Requests[a.ModelRequestID].holds[a.ID]
			if err == nil || p.calls != tc.calls || tools != 0 || h.State != tc.state {
				t.Fatal(err, p.calls, tools, h)
			}
		})
	}
}

func TestModelUnpricedUsageRemainsUnknown(t *testing.T) {
	p := &billingProbe{run: func(emit Sink) error { emit(Event{Type: EvCompleted, Usage: &Usage{InputTokens: 42}}); return nil }}
	ledger := NewMemLedger()
	g := New(securityRoute(), ledger, NewMemArtifacts(), Admission{}, nil, p)
	_, err := g.Generate(t.Context(), Scope{TenantID: "t", RunID: "r", StepID: "s"}, Request{ModelAlias: "default", MaxOutputTokens: 256}, nil)
	if err != nil || p.calls != 1 || ledger.Usage[1].State != UsageUnknown || ledger.Usage[1].Usage == nil || ledger.Usage[1].Usage.InputTokens != 42 {
		t.Fatal(err, p.calls, ledger.Usage)
	}
}

func TestPinnedRouteDoesNotChangeEndpoint(t *testing.T) {
	r := pricedRoute()
	p := &billingProbe{run: func(Sink) error { return &Error{Code: ErrProviderUnavailable, Delivery: NotSent} }}
	g := New(r.Pinned(), NewMemLedger(), NewMemArtifacts(), Admission{}, nil, p)
	_, err := g.Generate(t.Context(), Scope{TenantID: "t", RunID: "r", StepID: "s"}, Request{ModelAlias: "default", MaxOutputTokens: 256}, nil)
	if err == nil || p.calls != 1 || len(r.Aliases["default"]) != 2 {
		t.Fatal(err, p.calls, r.Aliases)
	}
}

func TestProvenNoChargeAllowsFreshAttemptButNoDuplicateCharge(t *testing.T) {
	for _, firstMissing := range []bool{false, true} {
		route := pricedRoute()
		p := &billingProbe{}
		p.run = func(emit Sink) error {
			if !firstMissing && p.calls == 1 {
				return &Error{Code: ErrRateLimited, Delivery: RejectedNoCharge}
			}
			emit(Event{Type: EvCompleted, Usage: &Usage{InputTokens: 1, OutputTokens: 1}})
			return nil
		}
		if firstMissing {
			route.Endpoints[0].ProviderID = "missing"
		} else {
			route.MaxAttempts = 1
		}
		ledger := NewMemLedger()
		send := func() error {
			g := New(route, ledger, NewMemArtifacts(), Admission{DailyBudgetMicros: 30000}, nil, p)
			_, err := g.Generate(t.Context(), Scope{TenantID: "t", RunID: "r", StepID: "s"}, Request{ModelAlias: "default", MaxOutputTokens: 10}, nil)
			return err
		}
		err := send()
		if firstMissing {
			if err != nil {
				t.Fatal(err)
			}
			route.Endpoints[0].ProviderID = p.ID()
		} else {
			if ge, ok := AsError(err); !ok || !ge.Retryable() {
				t.Fatal(err)
			}
			if err = send(); err != nil {
				t.Fatal(err)
			}
		}
		calls := p.calls
		if err = send(); err == nil || p.calls != calls {
			t.Fatal(firstMissing, p.calls, err)
		}
	}
}
