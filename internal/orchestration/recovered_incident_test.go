package orchestration

import (
	"testing"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/work"
	"go-sre-harness/internal/world"
)

func TestVerifyRecoveredIncidentAfterAbstention(t *testing.T) {
	for _, tc := range []struct {
		name                      string
		enabled, healthy, invalid bool
		want                      work.Status
	}{
		{"recovered", true, true, false, work.StatusSucceeded},
		{"disabled", false, true, false, work.StatusBlocked},
		{"missing", true, false, false, work.StatusBlocked},
		{"disallowed proposal", true, true, true, work.StatusBlocked},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, domain.RiskR2)
			tpl := mitigateTemplate()
			tpl.RequireMachineSuccess = true
			h.withTemplates(tpl)
			h.orch.VerifyRecoveredIncidents = tc.enabled
			spec := &outcome.Spec{AllOf: []outcome.Objective{{ID: "health", Kind: outcome.KindState, State: &outcome.StateExpr{Predicate: "healthy", Equals: "yes"}, Freshness: cpkit.Duration(time.Hour)}}}
			w := h.create(tpl.ID, spec)
			h.tick(1)
			if tc.healthy {
				_, _, err := h.store.AssertFact(h.ctx, world.Fact{TenantID: "t1", SubjectRef: w.Goal.PrimarySubject(), Predicate: "healthy", Value: "yes", Source: "monitor", TrustTier: world.TrustFirstParty, ObservedAt: h.clock.Now()})
				if err != nil {
					t.Fatal(err)
				}
			}
			result := map[string]any{"answer": "no active impact"}
			if tc.invalid {
				result["proposed_action"] = domain.ActionProposal{Name: "wrong", Target: w.Goal.PrimarySubject(), Args: []byte("{}")}
			}
			h.runs.finishAll(result, true)
			w = h.settle(w.ID, work.StatusSucceeded, work.StatusBlocked, work.StatusFailed)
			if w.Status != tc.want || h.exec.calls != 0 {
				t.Fatal(w.Status, w.Reason, h.events(w.ID))
			}
			if w.Status == work.StatusSucceeded && count(h.events(w.ID), "work.action_proposed") != 0 {
				t.Fatal("unexpected proposal")
			}
		})
	}
}
