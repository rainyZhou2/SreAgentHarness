package orchestration

import (
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/world"
)

func TestOutcomeRejectsConflictedOrExpiredWorldFacts(t *testing.T) {
	for _, tc := range []struct {
		name   string
		facts  func(time.Time) []world.Fact
		reason string
	}{
		{"conflict", func(time.Time) []world.Fact {
			return []world.Fact{{Source: "first", Value: "yes"}, {Source: "second", Value: "no"}}
		}, "conflict"},
		{"expired", func(now time.Time) []world.Fact {
			return []world.Fact{{Source: "first", Value: "yes", ExpiresAt: &now}}
		}, "expired"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, domain.RiskR1)
			now := h.clock.Now()
			subject := "service://prod/api"
			for _, fact := range tc.facts(now) {
				fact.TenantID, fact.SubjectRef, fact.Predicate = "t1", subject, "ready"
				if _, _, err := h.store.AssertFact(h.ctx, fact); err != nil {
					t.Fatal(err)
				}
			}
			spec := outcome.Spec{AllOf: []outcome.Objective{{ID: "ready", Kind: outcome.KindState, TargetRef: subject, State: &outcome.StateExpr{Predicate: "ready", Equals: "yes"}}}}
			ev := (&outcome.Evaluator{States: WorldFacts{World: h.world}}).Evaluate(h.ctx, spec, outcome.Input{TenantID: "t1", Now: now})
			if ev.Verdict != outcome.Inconclusive || !strings.Contains(ev.Objectives[0].Reason, tc.reason) {
				t.Fatalf("got %+v, expected inconclusive %s", ev, tc.reason)
			}
		})
	}
}

func TestOutcomeRestartsStabilityAfterKnownStateTransition(t *testing.T) {
	h := newHarness(t, domain.RiskR1)
	subject := "service://prod/api"
	assert := func(value string) {
		t.Helper()
		if _, _, err := h.store.AssertFact(h.ctx, world.Fact{
			TenantID: "t1", SubjectRef: subject, Predicate: "ready", Source: "probe", Value: value,
		}); err != nil {
			t.Fatal(err)
		}
	}
	spec := outcome.Spec{StableFor: cpkit.Duration(30 * time.Second), AllOf: []outcome.Objective{{
		ID: "ready", Kind: outcome.KindState, TargetRef: subject, State: &outcome.StateExpr{Predicate: "ready", Equals: "yes"},
	}}}
	e := outcome.Evaluator{States: WorldFacts{World: h.world}}
	assert("yes")
	first := e.Evaluate(h.ctx, spec, outcome.Input{TenantID: "t1", Now: h.clock.Now()})
	h.clock.Add(10 * time.Second)
	assert("no")
	h.clock.Add(20 * time.Second)
	assert("yes")
	got := e.Evaluate(h.ctx, spec, outcome.Input{TenantID: "t1", Now: h.clock.Now(), Previous: &first})
	if got.Verdict != outcome.Inconclusive {
		t.Fatalf("state stabilization survived a recorded rebound: %+v", got)
	}
}
