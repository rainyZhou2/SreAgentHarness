package orchestration

import (
	"slices"
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/work"
)

func TestDualBranchIntersectsPermissionsAndCancelsSiblingOnSharedCostCap(t *testing.T) {
	h := newHarness(t, domain.RiskR2)
	h.withTemplates(work.Template{
		ID:      "dual-investigate",
		Version: 1,
		Kind:    work.KindIncident,
		Stages: []work.Stage{
			{
				ID:    "investigate",
				Type:  work.StageAgents,
				Phase: "investigate",
				Agents: []work.AgentSpec{
					{
						Role:         "app_version",
						Required:     true,
						Subjects:     []string{"deployment://prod/search-bj"},
						AllowedTools: []string{"prometheus.query", "gitops.history", "argocd.app_status"},
						RunSpec:      work.RunSpec{Goal: "check version on ${subjects}"},
					},
					{
						Role:         "infra_dependency",
						Subjects:     []string{"service://prod/search-sh"},
						AllowedTools: []string{"prometheus.query", "otel.traces"},
						RunSpec:      work.RunSpec{Goal: "check infra on ${subjects}", Budget: &work.AgentBudget{MaxCostUSD: 5.0}},
					},
				},
			},
			{
				ID:     "mitigate",
				Type:   work.StageAction,
				Phase:  "mitigate",
				Action: &work.ActionSpec{FromProposal: "investigate", Allowed: []string{"deployment.rollback"}},
			},
		},
	})

	w, _, err := h.svc.Create(h.ctx, CreateRequest{
		TenantID:       "t1",
		ActorID:        "alice",
		IdempotencyKey: cpkit.NewID(),
		Kind:           work.KindIncident,
		TemplateID:     "dual-investigate",
		Title:          "search-api Beijing P99 high",
		Goal: work.GoalSpec{
			Intent:      "restore search-api P99",
			SubjectRefs: []string{"deployment://prod/search-bj", "service://prod/search-sh"},
			Constraints: work.Constraints{
				MaxCostUSD:   0.50,
				AllowedTools: []string{"prometheus.query", "gitops.history", "otel.traces"},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	h.tick(1)

	h.runs.mu.Lock()
	if len(h.runs.order) != 2 {
		h.runs.mu.Unlock()
		t.Fatalf("expected 2 parallel branch runs, got %d", len(h.runs.order))
	}
	appRun := h.runs.runs[h.runs.order[0]]
	infraRun := h.runs.runs[h.runs.order[1]]
	if !appRun.req.ReadOnly || !appRun.req.ToolsRestricted || !slices.Equal(appRun.req.Services, []string{"deployment://prod/search-bj"}) {
		h.runs.mu.Unlock()
		t.Fatalf("app_version scope/read-only mismatch: %+v", appRun.req)
	}
	// argocd.app_status was requested by the role, but excluded by parent Constraints.AllowedTools.
	if !slices.Equal(appRun.req.AllowedTools, []string{"prometheus.query", "gitops.history"}) {
		h.runs.mu.Unlock()
		t.Fatalf("app_version tool intersection mismatch: %v", appRun.req.AllowedTools)
	}
	if !infraRun.req.ReadOnly || !slices.Equal(infraRun.req.Services, []string{"service://prod/search-sh"}) ||
		!slices.Equal(infraRun.req.AllowedTools, []string{"prometheus.query", "otel.traces"}) {
		h.runs.mu.Unlock()
		t.Fatalf("infra_dependency intersection mismatch: %+v", infraRun.req)
	}
	// Complete app_version spending $0.60 (> $0.50 shared MaxCostUSD) while infra_dependency is still running.
	appRun.state = RunState{
		Status:    "COMPLETED",
		Terminal:  true,
		Succeeded: true,
		Result:    []byte(`{"answer":"version check","loop":{"cost_usd":0.60}}`),
	}
	infraRun.state = RunState{Status: "RUNNING"}
	h.runs.mu.Unlock()

	h.clock.Add(10 * time.Second)
	h.tick(2)

	got, err := h.store.GetWork(h.ctx, "t1", w.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != work.StatusBlocked || !strings.Contains(got.Reason, "cost budget exceeded") {
		t.Fatalf("expected shared cost budget block, got status=%s reason=%q", got.Status, got.Reason)
	}
	if !slices.Contains(h.runs.cancelled, h.runs.order[1]) {
		t.Fatalf("sibling run must be cancelled once cumulative cost breaches shared cap: cancelled=%v", h.runs.cancelled)
	}
}

func TestDualBranchRejectsScopeWideningAndConflictingActionProposals(t *testing.T) {
	t.Run("scope_widening_blocked", func(t *testing.T) {
		h := newHarness(t, domain.RiskR2)
		h.withTemplates(work.Template{
			ID:      "escape-scope",
			Version: 1,
			Stages: []work.Stage{{
				ID:   "investigate",
				Type: work.StageAgents,
				Agents: []work.AgentSpec{{
					Role:     "infra_dependency",
					Subjects: []string{"service://prod/other-tenant-svc"},
					RunSpec:  work.RunSpec{Goal: "inspect"},
				}},
			}},
		})
		w := h.create("escape-scope", nil)
		h.tick(2)
		got, err := h.store.GetWork(h.ctx, "t1", w.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.Status != work.StatusBlocked || len(h.runs.order) != 0 {
			t.Fatalf("expected out-of-scope branch to block before reserving run: status=%s runs=%d reason=%q",
				got.Status, len(h.runs.order), got.Reason)
		}
	})

	t.Run("conflicting_proposals_blocked", func(t *testing.T) {
		h := newHarness(t, domain.RiskR2)
		h.withTemplates(work.Template{
			ID:      "dual-conflict",
			Version: 1,
			Stages: []work.Stage{
				{
					ID:   "investigate",
					Type: work.StageAgents,
					Agents: []work.AgentSpec{
						{Role: "app_version", Required: true, RunSpec: work.RunSpec{Goal: "check version"}},
						{Role: "infra_dependency", RunSpec: work.RunSpec{Goal: "check infra"}},
					},
				},
				{
					ID:    "mitigate",
					Type:  work.StageAction,
					Phase: "mitigate",
					Action: &work.ActionSpec{
						FromProposal: "investigate",
						Allowed:      []string{"deployment.rollback", "deployment.scale"},
					},
				},
			},
		})
		w := h.create("dual-conflict", nil)
		h.tick(1)
		h.runs.mu.Lock()
		h.runs.runs[h.runs.order[0]].state = RunState{
			Status: "COMPLETED", Terminal: true, Succeeded: true,
			Result: []byte(`{"answer":"rollback","proposed_action":{"name":"deployment.rollback","target":"deployment://prod/checkout","args":{"revision":1}}}`),
		}
		h.runs.runs[h.runs.order[1]].state = RunState{
			Status: "COMPLETED", Terminal: true, Succeeded: true,
			Result: []byte(`{"answer":"scale","proposed_action":{"name":"deployment.scale","target":"deployment://prod/checkout","args":{"replicas":6}}}`),
		}
		h.runs.mu.Unlock()
		h.clock.Add(10 * time.Second)
		h.tick(3)

		got, err := h.store.GetWork(h.ctx, "t1", w.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.Status != work.StatusBlocked || !strings.Contains(got.Reason, "conflicting actions") {
			t.Fatalf("expected conflicting parallel proposals to block for human decision: status=%s reason=%q", got.Status, got.Reason)
		}
		acts, _ := h.store.ListActions(h.ctx, "t1", w.ID)
		if len(acts) != 0 {
			t.Fatalf("conflicting proposals must not auto-propose an arbitrary action: %+v", acts)
		}
	})
}
