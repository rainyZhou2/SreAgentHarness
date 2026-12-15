package orchestration

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/envctx"
	"go-sre-harness/internal/obs"
	"go-sre-harness/internal/work"
	"go-sre-harness/internal/world"
)

type staticGatherProvider struct {
	name string
	fn   func(context.Context, envctx.Query) ([]domain.ContextFact, error)
}

func (p staticGatherProvider) Name() string { return p.name }
func (p staticGatherProvider) Facts(ctx context.Context, q envctx.Query) ([]domain.ContextFact, error) {
	return p.fn(ctx, q)
}

func TestInitialSnapshotSharesEvidenceAndSurvivesOptionalTimeout(t *testing.T) {
	h := newHarness(t, domain.RiskR1)
	reg := obs.NewRegistry()
	h.orch.Metrics = NewMetrics(reg, h.store)
	h.orch.World = h.world

	target := "deployment://prod/checkout"
	now := h.clock.Now()
	if _, _, err := h.store.AssertFact(h.ctx, world.Fact{
		TenantID:   "t1",
		SubjectRef: target,
		Predicate:  "replicas",
		Value:      "4",
		Source:     "k8s",
		TrustTier:  world.TrustFirstParty,
		ValidFrom:  now,
		ObservedAt: now,
	}); err != nil {
		t.Fatal(err)
	}

	h.orch.InitialGatherer = &envctx.Gatherer{
		Timeout:        30 * time.Millisecond,
		TotalTimeout:   50 * time.Millisecond,
		MaxConcurrency: 2,
		Log:            quiet,
		Providers: []envctx.Provider{
			staticGatherProvider{name: "prom_golden", fn: func(_ context.Context, _ envctx.Query) ([]domain.ContextFact, error) {
				at := h.clock.Now()
				return []domain.ContextFact{{
					Kind:    "golden_metric",
					Subject: target,
					Summary: "p99=820ms error_rate=4.1%",
					Ref:     "prom://golden/checkout",
					Trust:   "T2",
					At:      &at,
				}}, nil
			}},
			staticGatherProvider{name: "k8s_events", fn: func(_ context.Context, _ envctx.Query) ([]domain.ContextFact, error) {
				at := h.clock.Now()
				return []domain.ContextFact{{
					Kind:    "recent_event",
					Subject: target,
					Summary: "Warning BackOff container checkout-worker",
					Ref:     "k8s://events/prod/checkout",
					Trust:   "T1",
					At:      &at,
				}}, nil
			}},
			staticGatherProvider{name: "optional_mesh_telemetry", fn: func(ctx context.Context, _ envctx.Query) ([]domain.ContextFact, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			}},
		},
	}

	w := h.create("incident", nil)
	h.clock.Add(2 * time.Second)
	h.settle(w.ID, work.StatusActive)

	ledger, err := h.store.ListEvidence(h.ctx, "t1", w.ID, 50)
	if err != nil {
		t.Fatal(err)
	}
	if len(ledger) != 3 {
		t.Fatalf("expected 2 valid initial facts + 1 partial gap evidence record, got %d: %+v", len(ledger), ledger)
	}
	ledgerSet := map[string]bool{}
	hasPartialGap := false
	for _, rec := range ledger {
		ledgerSet["evidence:"+rec.ID] = true
		if rec.Quality == "partial" && strings.Contains(rec.Summary, "optional_mesh_telemetry:timeout") {
			hasPartialGap = true
		}
	}
	if !hasPartialGap {
		t.Fatalf("expected partial gap evidence for timed-out optional provider: %+v", ledger)
	}

	events, err := h.store.ListWorkEvents(h.ctx, "t1", w.ID, 0, 50)
	if err != nil {
		t.Fatal(err)
	}
	var startedAssignments []Assignment
	for _, ev := range events {
		if ev.Type != "work.runs_started" {
			continue
		}
		var payload struct {
			Assignments []Assignment `json:"assignments"`
		}
		if err := json.Unmarshal(ev.Payload, &payload); err != nil {
			t.Fatal(err)
		}
		startedAssignments = payload.Assignments
	}
	if len(startedAssignments) == 0 {
		t.Fatal("expected work.runs_started event with assignments")
	}
	shared := startedAssignments[0].SharedEvidenceRefs
	if len(shared) != len(ledger) {
		t.Fatalf("expected assignment SharedEvidenceRefs (%v) to match operator ledger (%d)", shared, len(ledger))
	}
	for _, ref := range shared {
		if !ledgerSet[ref] {
			t.Fatalf("assignment ref %s missing from operator evidence ledger", ref)
		}
	}

	h.runs.mu.Lock()
	firstGoal := h.runs.runs[h.runs.order[0]].req.Goal
	h.runs.mu.Unlock()
	for _, ref := range shared {
		if !strings.Contains(firstGoal, ref) {
			t.Fatalf("expected first-turn agent prompt to reference shared %s, got:\n%s", ref, firstGoal)
		}
	}

	var b strings.Builder
	reg.Write(context.Background(), &b)
	if !strings.Contains(b.String(), `harness_first_valid_evidence_seconds_count{kind="incident"} 1`) {
		t.Fatalf("expected harness_first_valid_evidence_seconds metric, got:\n%s", b.String())
	}
}

type requiredFactExecutor struct {
	desc action.Descriptor
}

func (e requiredFactExecutor) Descriptor() action.Descriptor { return e.desc }
func (e requiredFactExecutor) Preflight(context.Context, action.Plan) (action.PreflightResult, error) {
	return action.PreflightResult{Allowed: true}, nil
}
func (e requiredFactExecutor) Execute(context.Context, action.Plan, string) (json.RawMessage, error) {
	return json.RawMessage(`{"applied":true}`), nil
}
func (e requiredFactExecutor) Inspect(context.Context, action.Plan) (action.InspectResult, error) {
	applied := true
	return action.InspectResult{Applied: &applied}, nil
}

func TestExpiredCriticalFactForcesFreshPreflightBeforeWrite(t *testing.T) {
	h := newHarness(t, domain.RiskR1)
	target := "deployment://prod/checkout"
	desc := action.Descriptor{
		Name:            "guarded_patch",
		Version:         "1",
		Risk:            domain.RiskR1,
		ResourceKinds:   []string{"deployment"},
		IdempotencyMode: action.IdemNative,
		BlastRadius:     "single_resource",
		VersionFact:     "resource_version",
		RequiredFacts:   []string{"ready_replicas"},
	}
	if err := h.acts.Registry.Register(requiredFactExecutor{desc: desc}); err != nil {
		t.Fatal(err)
	}
	h.acts.World = h.world
	h.acts.FreshFor = 2 * time.Minute

	now := h.clock.Now()
	exp := now.Add(30 * time.Second)
	for _, f := range []world.Fact{
		{TenantID: "t1", SubjectRef: target, Predicate: "resource_version", Value: "rv-1", Source: "k8s", TrustTier: world.TrustFirstParty, ValidFrom: now, ObservedAt: now},
		{TenantID: "t1", SubjectRef: target, Predicate: "ready_replicas", Value: "4", Source: "k8s", TrustTier: world.TrustFirstParty, ValidFrom: now, ObservedAt: now, ExpiresAt: &exp},
	} {
		if _, _, err := h.store.AssertFact(h.ctx, f); err != nil {
			t.Fatal(err)
		}
	}

	w := h.create("incident", nil)
	rec, err := h.acts.Propose(h.ctx, action.ProposeRequest{
		TenantID:       "t1",
		WorkID:         w.ID,
		StageID:        "act",
		Name:           "guarded_patch",
		Target:         target,
		AllowedTargets: []string{target},
		Args:           json.RawMessage(`{"replicas":5}`),
		ProposedBy:     "agent",
		WritesMode:     "preauthorized",
	})
	if err != nil {
		t.Fatal(err)
	}
	if rec.State != action.StateReady {
		t.Fatalf("expected action READY after preflight with valid facts, got %s (%s)", rec.State, rec.Reason)
	}

	// Advance past ready_replicas expiry before Execute runs.
	h.clock.Add(45 * time.Second)
	rejected, err := h.acts.Execute(h.ctx, "t1", rec.ID)
	if !errors.Is(err, action.ErrPrecondition) {
		t.Fatalf("expected ErrPrecondition on expired critical fact, got err=%v", err)
	}
	if rejected.State != action.StateRejected || !strings.Contains(rejected.Reason, "ready_replicas") {
		t.Fatalf("expected expired critical fact to reject execution and require fresh preflight, got state=%s reason=%q", rejected.State, rejected.Reason)
	}
}
