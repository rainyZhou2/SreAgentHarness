package orchestration

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/evidence"
	"go-sre-harness/internal/obs"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/work"
)

type lifecycleProbe struct {
	observe func(context.Context, LifecycleRequest) (BreachMeasurement, error)
	measure func(context.Context, LifecycleRequest, TrialRequest) (TrialMeasurement, error)
	replay  func(context.Context, LifecycleRequest) (FailbackSample, error)
}

func TestLifecycleAcceptanceClosesReplayWithWork(t *testing.T) {
	d := driver{w: work.Work{Generation: 4, Kind: work.KindRequest, Status: work.StatusVerifying}}
	ev := &outcome.Evaluation{ID: "outcome"}
	if m := d.succeed(ev).m; len(m.Events) != 0 {
		t.Fatal("ordinary verification must not close a replay")
	}
	d.w.Template.RequireFailback = true
	m := d.succeed(ev).m
	if m.Outcome != ev || m.Status == nil || *m.Status != work.StatusSucceeded || len(m.Events) != 1 {
		t.Fatal("missing atomic acceptance", m)
	}
	event := m.Events[0]
	if event.Type != "work.lifecycle.closed" || event.CorrelationKey != "4" || event.CausationID != ev.ID {
		t.Fatal(event)
	}
	var p lifecycleProgress
	if err := json.Unmarshal(mustJSON(event.Payload), &p); err != nil || p.Generation != 4 || p.Phase != "accepted" || p.Verdict != "passed" {
		t.Fatal(p, err)
	}
}

func (p lifecycleProbe) Observe(ctx context.Context, r LifecycleRequest) (BreachMeasurement, error) {
	return p.observe(ctx, r)
}
func (p lifecycleProbe) Measure(ctx context.Context, r LifecycleRequest, t TrialRequest) (TrialMeasurement, error) {
	return p.measure(ctx, r, t)
}
func (p lifecycleProbe) Replay(ctx context.Context, r LifecycleRequest) (FailbackSample, error) {
	return p.replay(ctx, r)
}

func lifecycleFixture(t *testing.T) (*harness, LifecycleGrant) {
	h := newHarness(t, domain.RiskR2)
	inc, fix := mitigateTemplate(), mitigateTemplate()
	inc.RequireMachineSuccess = true
	fix.ID, fix.Kind, fix.RequireMachineSuccess, fix.RequireFailback = "correction", work.KindRequest, true, true
	fix.Stages[2].Verify.RecheckEvery = cpkit.Duration(5 * time.Second)
	h.withTemplates(inc, fix)
	g := LifecycleGrant{Action: "deployment.rollback", ActionVersion: "1", Subject: "service://test/api", Target: "deployment://test/api", Field: "route", IncidentBefore: "original", IncidentAfter: "alternate", CorrectionAfter: "corrected", IncidentTemplate: inc.ID, IncidentVersion: 1, CorrectionTemplate: fix.ID, CorrectionVersion: 1, Objective: "errors", Owner: "oncall", StableFor: cpkit.Duration(20 * time.Second), DueAfter: cpkit.Duration(time.Hour)}
	h.acts.Allowed = []string{g.Action}
	h.acts.Scope = []string{g.Target}
	return h, g
}

func TestLifecycleGrantScope(t *testing.T) {
	h, g := lifecycleFixture(t)
	create := func(grants ...LifecycleGrant) error {
		_, err := NewLifecycle(h.svc, "tenant", "verifier", grants, lifecycleProbe{})
		return err
	}
	if err := create(g); err != nil {
		t.Fatal(err)
	}
	if create() == nil || create(g, g) == nil {
		t.Fatal("missing or ambiguous authorization")
	}
	for _, change := range []func(*LifecycleGrant){
		func(g *LifecycleGrant) { g.Target = "deployment://test/*" },
		func(g *LifecycleGrant) { g.IncidentVersion++ },
		func(g *LifecycleGrant) { g.Action = "unlisted" },
		func(g *LifecycleGrant) { g.CorrectionTemplate = g.IncidentTemplate },
		func(g *LifecycleGrant) { g.StableFor = 0 },
		func(g *LifecycleGrant) { g.StableFor = cpkit.Duration(5 * time.Second) },
		func(g *LifecycleGrant) { g.DueAfter = g.StableFor },
		func(g *LifecycleGrant) { g.Owner = "" },
		func(g *LifecycleGrant) { g.IncidentBefore = "" },
		func(g *LifecycleGrant) { g.IncidentAfter = g.IncidentBefore },
		func(g *LifecycleGrant) { g.CorrectionAfter = g.IncidentBefore },
		func(g *LifecycleGrant) { g.CorrectionAfter = "*" },
	} {
		bad := g
		change(&bad)
		if err := create(bad); !errors.Is(err, ErrLifecycleScope) {
			t.Fatalf("accepted invalid grant %+v: %v", bad, err)
		}
	}
	h.acts.DryRun = true
	if create(g) == nil {
		t.Fatal("dry run must not acquire authority")
	}
}

func TestLifecycleIgnoresForeignAndUnverifiedActions(t *testing.T) {
	h, g := lifecycleFixture(t)
	w := lifecycleIncident(t, h, g)
	a, err := h.store.LatestWorkAction(h.ctx, w.TenantID, w.ID)
	if err != nil {
		t.Fatal(err)
	}
	l, err := NewLifecycle(h.svc, w.TenantID, "verifier", []LifecycleGrant{g}, lifecycleProbe{})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := l.authorized(w, a); !ok {
		t.Fatal("eligible incident ignored")
	}
	for _, change := range []func(*work.Work, *action.Record){
		func(w *work.Work, a *action.Record) { w.TenantID = "other" },
		func(w *work.Work, a *action.Record) { a.DryRun = true },
		func(w *work.Work, a *action.Record) { a.Generation++ },
		func(w *work.Work, a *action.Record) { a.ApprovalLog = nil },
		func(w *work.Work, a *action.Record) { a.TargetUID = "" },
		func(w *work.Work, a *action.Record) { a.StageID = "other" },
		func(w *work.Work, a *action.Record) {
			w.Goal.Success = &outcome.Spec{AllOf: []outcome.Objective{{ID: g.Objective, Kind: outcome.KindMetric, Metric: &outcome.MetricExpr{Operator: outcome.OpLTE, Threshold: .01}}, {ID: "second", Kind: outcome.KindMetric, TargetRef: g.Subject}}}
		},
		func(w *work.Work, a *action.Record) {
			a.Preflight = &action.PreflightResult{Allowed: true, Preview: &action.ChangePreview{Diffs: []action.FieldDiff{{Field: g.Field, Before: g.IncidentAfter, After: g.IncidentBefore}}}}
		},
		func(w *work.Work, a *action.Record) { a.ActionVersion = "2" },
		func(w *work.Work, a *action.Record) { a.State = action.StateVerifying },
		func(w *work.Work, a *action.Record) { a.Inspect = nil },
		func(w *work.Work, a *action.Record) { a.CompensatesID = "prior" },
		func(w *work.Work, a *action.Record) {
			a.ApprovalLog = []action.Approval{{ApproverID: "verifier", Decision: "approve", IntentHash: a.IntentHash, At: *a.DispatchedAt}}
		},
		func(w *work.Work, a *action.Record) { w.Goal.Labels = map[string]string{"environment": "other"} },
	} {
		ww, aa := w, a
		change(&ww, &aa)
		if _, ok := l.authorized(ww, aa); ok {
			t.Fatal("unbound delegation accepted")
		}
	}
}

func lifecycleIncident(t *testing.T, h *harness, g LifecycleGrant) work.Work {
	t.Helper()
	spec := &outcome.Spec{AllOf: []outcome.Objective{{ID: g.Objective, Kind: outcome.KindMetric, TargetRef: g.Subject, Window: cpkit.Duration(15 * time.Second), Metric: &outcome.MetricExpr{Source: "metrics", Query: "rate", Operator: outcome.OpLTE, Threshold: 0.01, Aggregate: outcome.AggAll}}}}
	m := spec.AllOf[0].Metric
	m.Experiment = g.Measure
	if g.Measure == outcome.RequestsPerSecond {
		m.Operator, m.Threshold = outcome.OpGTE, 20
	}
	w, _, err := h.svc.Create(h.ctx, CreateRequest{TenantID: "tenant", ActorID: "caller", Kind: work.KindIncident, Title: "incident", TemplateID: g.IncidentTemplate, IdempotencyKey: cpkit.NewID(), Goal: work.GoalSpec{Intent: "recover", SubjectRefs: []string{g.Subject, g.Target}, Success: spec, Constraints: work.Constraints{ProductionWrites: work.WritesApprovalRequired}}})
	if err != nil {
		t.Fatal(err)
	}
	w = lifecycleVerify(t, h, w, g, "original", "alternate")
	h.clock.Add(time.Minute)
	now := h.clock.Now()
	ev := outcome.Evaluation{SpecHash: w.Goal.Success.Hash(), Verdict: outcome.Satisfied, RawVerdict: outcome.Satisfied, EvaluatedAt: now, Objectives: []outcome.ObjectiveResult{{ID: g.Objective, Kind: outcome.KindMetric, Verdict: outcome.Satisfied}}}
	status := work.StatusSucceeded
	w, err = h.store.ApplyWork(h.ctx, work.Mutation{TenantID: w.TenantID, WorkID: w.ID, ActorType: "system", Status: &status, Outcome: &ev, Now: now})
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func lifecycleVerify(t *testing.T, h *harness, w work.Work, g LifecycleGrant, before, after string) work.Work {
	t.Helper()
	h.clock.Add(time.Second)
	now := h.clock.Now()
	dispatch := now.Add(time.Second)
	p := action.Plan{ID: cpkit.NewID(), WorkID: w.ID, Generation: w.Generation, TenantID: w.TenantID, ActionName: g.Action, ActionVersion: g.ActionVersion, StageID: w.Template.Stages[1].ID, TargetUID: "uid", TargetRef: g.Target, TargetVersion: "version-" + before, Approvals: 1, CreatedAt: now, ExpiresAt: now.Add(time.Hour), Risk: domain.RiskR2, ProposedBy: "proposer"}
	p.Seal()
	h.clock.Add(2 * time.Second)
	yes := true
	a := action.Record{Plan: p, State: action.StateVerified, UpdatedAt: h.clock.Now(), DispatchedAt: &dispatch, ApprovalLog: []action.Approval{{ApproverID: "reviewer", At: now, Decision: "approve", IntentHash: p.IntentHash}}, Preflight: &action.PreflightResult{Allowed: true, Preview: &action.ChangePreview{Diffs: []action.FieldDiff{{Field: g.Field, Before: before, After: after}}}}, Inspect: &action.InspectResult{Applied: &yes, Ready: &yes, ObservedVersion: "version-" + after}}
	if _, _, err := h.store.CreateAction(h.ctx, a); err != nil {
		t.Fatal(err)
	}
	for _, status := range []work.Status{work.StatusActive, work.StatusVerifying} {
		stage := len(w.Template.Stages) - 1
		st := stageState{StageID: w.Template.Stages[stage].ID, Generation: w.Generation, StartedAt: h.clock.Now()}
		var err error
		w, err = h.store.ApplyWork(h.ctx, work.Mutation{TenantID: w.TenantID, WorkID: w.ID, ActorType: "system", Status: &status, Stage: &stage, StageState: mustJSON(st), Now: h.clock.Now()})
		if err != nil {
			t.Fatal(err)
		}
	}
	return w
}

func TestLifecycleRecoveryAndFailback(t *testing.T) {
	t.Run("continuous", func(t *testing.T) { lifecycleRecoveryAndFailback(t, false) })
	t.Run("interrupted", func(t *testing.T) { lifecycleRecoveryAndFailback(t, true) })
}

func lifecycleRecoveryAndFailback(t *testing.T, interrupted bool) {
	h, g := lifecycleFixture(t)
	w := lifecycleIncident(t, h, g)
	reg := obs.NewRegistry()
	h.svc.Metrics = NewMetrics(reg, nil)
	keys := map[string]int64{}
	check := func(r LifecycleRequest) {
		if r.Tenant != w.TenantID || r.Actor != "verifier" || r.Fence <= keys[r.IdempotencyKey] || r.IdempotencyKey == "" || r.Target != g.Target || r.Subject != g.Subject {
			t.Fatalf("invalid request %+v", r)
		}
		keys[r.IdempotencyKey] = r.Fence
	}
	probes, first, second, polls := 0, 0, 0, 0
	var control, replay string
	p := lifecycleProbe{
		observe: func(ctx context.Context, r LifecycleRequest) (BreachMeasurement, error) {
			check(r)
			probes++
			return BreachMeasurement{ObservedAt: r.DispatchedAt, Ratio: 0.5}, nil
		},
		measure: func(ctx context.Context, r LifecycleRequest, p TrialRequest) (TrialMeasurement, error) {
			check(r)
			start := h.clock.Now()
			if p.ControlFirst != (r.Candidate != nil) || r.Candidate != nil && *r.Candidate != (action.FieldDiff{Field: g.Field, Before: g.IncidentAfter, After: g.CorrectionAfter}) {
				t.Fatal("candidate does not match grant")
			}
			if p.ControlFirst {
				second++
				if second == 1 {
					control = r.IdempotencyKey
					return TrialMeasurement{}, ErrLifecyclePending
				}
				if control != r.IdempotencyKey {
					t.Fatal("control idempotency changed")
				}
			} else {
				first++
			}
			h.clock.Add(time.Second)
			unit := func(value string, n int) evidence.TrialArm {
				return evidence.TrialArm{Value: value, Unit: cpkit.NewID(), Digest: cpkit.HashBytes([]byte(value)), Input: cpkit.HashBytes([]byte("inputs")), Samples: 50, Failures: n}
			}
			return TrialMeasurement{Context: cpkit.HashBytes([]byte("experiment")), Trial: evidence.MatchedTrial{Start: start, End: h.clock.Now(), Candidate: unit(p.Intervention.Before, 25), Control: unit(p.Intervention.After, 0), ControlFirst: p.ControlFirst}}, nil
		},
		replay: func(ctx context.Context, r LifecycleRequest) (FailbackSample, error) {
			check(r)
			polls++
			if polls == 1 {
				replay = r.IdempotencyKey
				return FailbackSample{}, ErrLifecyclePending
			}
			if replay != r.IdempotencyKey {
				t.Fatal("duplicate replay")
			}
			start := r.VerificationStart
			if polls == 2 {
				h.clock.Add(45 * time.Second)
			}
			b := evidence.RouteWindow{Start: start, End: start.Add(15 * time.Second), Requests: 50, PrimaryOK: 50}
			impaired := evidence.RouteWindow{Start: b.End, End: b.End.Add(15 * time.Second), Requests: 50, FallbackOK: 50, Exposures: 50}
			returned := evidence.RouteWindow{Start: impaired.End, End: h.clock.Now(), Requests: 50, PrimaryOK: 50}
			if polls == 4 {
				returned.PrimaryOK--
				returned.Failures++
			}
			return FailbackSample{ActionID: r.ActionID, IntentHash: r.IntentHash, Subject: r.Subject, Target: r.Target, TargetUID: r.TargetUID, Version: r.Version, Diff: r.Diff, Baseline: b, Replay: impaired, Return: returned}, nil
		}}
	tick := func(id string) lifecycleProgress {
		h.clock.Add(2 * time.Second)
		l, err := NewLifecycle(h.svc, w.TenantID, "verifier", []LifecycleGrant{g}, p)
		if err != nil {
			t.Fatal(err)
		}
		if err = l.Advance(h.ctx, id); err != nil {
			t.Fatal(err)
		}
		checkpoint, err := h.store.LifecycleCheckpoint(h.ctx, w.TenantID, id)
		if err != nil {
			t.Fatal(err)
		}
		var result lifecycleProgress
		if err = json.Unmarshal(checkpoint.Payload, &result); err != nil {
			t.Fatal(err)
		}
		return result
	}
	tick(w.ID)
	result := tick(w.ID)
	tick(w.ID)
	if probes != 1 || first != 1 || second != 2 || result.CorrectionID == "" {
		t.Fatal(probes, first, second, result)
	}
	fix, err := h.store.GetWork(h.ctx, w.TenantID, result.CorrectionID)
	if err != nil || fix.Status != work.StatusNew || fix.Goal.Constraints.ProductionWrites != work.WritesApprovalRequired || !fix.Template.RequireFailback || fix.Goal.Labels["source_work"] != w.ID {
		t.Fatal(fix, err)
	}
	fix = lifecycleVerify(t, h, fix, g, "alternate", "corrected")
	tick(fix.ID)
	tick(fix.ID)
	result = tick(fix.ID)
	if polls != 3 || result.FactID == "" || result.Verdict != "passed" {
		t.Fatal(result, polls)
	}
	updated, err := h.store.GetWork(h.ctx, w.TenantID, fix.ID)
	if err != nil || updated.Status != work.StatusVerifying {
		t.Fatal("must leave acceptance to evaluator", updated, err)
	}

	t.Run("deadline precedes evaluation", func(t *testing.T) {
		d := driver{o: h.orch, w: updated}
		stage, _ := updated.CurrentStage()
		st := d.state(stage)
		st.StartedAt = h.clock.Now().Add(-stage.Verify.Timeout.D())
		s, err := d.verifyStage(h.ctx, stage, st)
		if err != nil || s.m.Status == nil || *s.m.Status != work.StatusBlocked || s.m.Outcome != nil {
			t.Fatal("expired failback reached evaluation", s.m.Status, err)
		}
	})

	wantPolls := 4
	if interrupted {
		wantPolls = 3
		// Crash after the traffic receipt is committed and before the world fact is written.
		cp, err := h.store.LifecycleCheckpoint(h.ctx, w.TenantID, fix.ID)
		if err != nil {
			t.Fatal(err)
		}
		result.Sample.Return.PrimaryOK--
		result.Sample.Return.Failures++
		result.Sample.Return.End = result.Sample.Return.End.Add(time.Second)
		result.Phase, result.Verdict, result.FactID = "running", "failed", ""
		if _, err := h.store.AppendLifecycle(h.ctx, updated, result.ActionID, "verifier", cp.Seq, mustJSON(result), false); err != nil {
			t.Fatal(err)
		}
		expireLifecycleClaim(t, h, fix)
	}
	failed := tick(fix.ID)
	tick(fix.ID)
	if failed.Verdict != "failed" || polls != wantPolls {
		t.Fatal("regression accepted or repeated", failed, polls)
	}
	var metrics strings.Builder
	reg.Write(h.ctx, &metrics)
	for _, phase := range []string{"correction_opened", "replay_failed"} {
		if !strings.Contains(metrics.String(), `harness_work_lifecycle_total{phase="`+phase+`"} 1`) {
			t.Fatalf("missing %s observer metric", phase)
		}
	}
	t.Run("closed replay prevents automatic acceptance", func(t *testing.T) {
		d := driver{o: h.orch, w: updated}
		stage, _ := updated.CurrentStage()
		s, err := d.verifyStage(h.ctx, stage, d.state(stage))
		if err != nil || s.m.Status == nil || *s.m.Status != work.StatusBlocked || s.m.Outcome != nil {
			t.Fatal("closed replay reached evaluation", s.m.Status, err)
		}
		// A completed observation may race a verifier holding the same Work version.
		_, err = h.store.ApplyWork(h.ctx, work.Mutation{TenantID: updated.TenantID, WorkID: updated.ID,
			ExpectedVersion: updated.Version, ActorType: "system", Now: h.clock.Now(),
			RequireOpenLifecycle: true, Events: []work.NewEvent{{Type: "work.lifecycle.closed", CorrelationKey: "1"}}})
		if !errors.Is(err, work.ErrVersionConflict) {
			t.Fatal("lost closure fence", err)
		}
	})
	lifecycleManualRetry(t, h, fix, *failed.Sample, tick)
	if polls != wantPolls {
		t.Fatal("a manual retry started a second fault")
	}
}

func lifecycleManualRetry(t *testing.T, h *harness, fix work.Work, old FailbackSample, tick func(string) lifecycleProgress) {
	t.Helper()
	set := func(status work.Status) {
		_, err := h.store.ApplyWork(h.ctx, work.Mutation{TenantID: fix.TenantID, WorkID: fix.ID, ActorType: "system", Status: &status, Now: h.clock.Now()})
		if err != nil {
			t.Fatal(err)
		}
	}
	set(work.StatusBlocked)
	_, err := h.svc.Command(h.ctx, CommandRequest{TenantID: fix.TenantID, WorkID: fix.ID, ActorID: "operator", IdempotencyKey: "manual", Type: work.CmdResolve, Payload: mustJSON(CommandPayload{Retry: true})})
	if err != nil {
		t.Fatal(err)
	}
	set(work.StatusVerifying)
	tick(fix.ID)
	if _, err := h.svc.RecordFailback(h.ctx, fix.TenantID, fix.ID, old); !errors.Is(err, work.ErrInvalid) {
		t.Fatal("stale observation accepted", err)
	}
	start := h.clock.Now()
	h.clock.Add(time.Minute)
	sample := old
	sample.Baseline.Start, sample.Baseline.End = start, start.Add(20*time.Second)
	sample.Replay.Start, sample.Replay.End = sample.Baseline.End, start.Add(40*time.Second)
	sample.Return.Start, sample.Return.End = sample.Replay.End, h.clock.Now()
	sample.Return.PrimaryOK, sample.Return.Failures = sample.Return.Requests, 0
	fact, err := h.svc.RecordFailback(h.ctx, fix.TenantID, fix.ID, sample)
	if err != nil || fact.Value != "passed" {
		t.Fatal("new operator-authorized verification failed", fact, err)
	}
}

func TestLifecycleFailureBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name       string
		observeErr error
		tries      int
		code       string
	}{
		{"permanent", errors.New("private observer data"), 1, "observer"},
		{"transient", ErrLifecycleTransient, 3, "transient"},
		{"timeout", context.DeadlineExceeded, 3, "timeout"},
		{"outside incident", nil, 1, "invalid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, g := lifecycleFixture(t)
			w := lifecycleIncident(t, h, g)
			var calls int
			var request LifecycleRequest
			p := lifecycleProbe{observe: func(ctx context.Context, r LifecycleRequest) (BreachMeasurement, error) {
				if _, ok := ctx.Deadline(); !ok {
					t.Fatal("unbounded call")
				}
				if calls > 0 && (request.IdempotencyKey != r.IdempotencyKey || request.Fence >= r.Fence) {
					t.Fatal("lost retry identity")
				}
				calls++
				request = r
				return BreachMeasurement{ObservedAt: r.DispatchedAt.Add(time.Second), Ratio: 0.5}, tc.observeErr
			}}
			lifecycle, err := NewLifecycle(h.svc, w.TenantID, "verifier", []LifecycleGrant{g}, p)
			if err != nil {
				t.Fatal(err)
			}
			for i := range tc.tries {
				if err = lifecycle.Advance(h.ctx, w.ID); err == nil {
					t.Fatal("failed observation not reported")
				}
				if err = lifecycle.Advance(h.ctx, w.ID); err != nil || calls != i+1 {
					t.Fatal("unbounded retry", calls, err)
				}
				h.clock.Add(time.Minute)
			}
			if err = lifecycle.Advance(h.ctx, w.ID); err != nil || calls != tc.tries {
				t.Fatal("terminal retry", err, calls)
			}
			checkpoint, err := h.store.LifecycleCheckpoint(h.ctx, w.TenantID, w.ID)
			var progress lifecycleProgress
			if err != nil || !checkpoint.Closed || json.Unmarshal(checkpoint.Payload, &progress) != nil || progress.Cause != tc.code || progress.Operation != "observe" || progress.Key != request.IdempotencyKey || strings.Contains(string(checkpoint.Payload), "private") {
				t.Fatalf("unexpected audit state %s, %v", checkpoint.Payload, err)
			}
		})
	}
}

func TestLifecycleCancellationAndExpiredClaim(t *testing.T) {
	h, g := lifecycleFixture(t)
	w := lifecycleIncident(t, h, g)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	entered := make(chan LifecycleRequest, 1)
	p := lifecycleProbe{observe: func(ctx context.Context, r LifecycleRequest) (BreachMeasurement, error) {
		entered <- r
		<-ctx.Done()
		return BreachMeasurement{}, ctx.Err()
	}}
	lifecycle, err := NewLifecycle(h.svc, w.TenantID, "verifier", []LifecycleGrant{g}, p)
	if err != nil {
		t.Fatal(err)
	}
	finished := make(chan error, 1)
	go func() { finished <- lifecycle.Advance(ctx, w.ID) }()
	var first LifecycleRequest
	select {
	case first = <-entered:
	case err := <-finished:
		t.Fatal("did not call observer", err)
	case <-time.After(5 * time.Second):
		t.Fatal("blocked observer")
	}
	if err = lifecycle.Advance(t.Context(), w.ID); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err = <-finished; !errors.Is(err, context.Canceled) {
		t.Fatal("cancellation lost", err)
	}
	expireLifecycleClaim(t, h, w)
	p.observe = func(ctx context.Context, r LifecycleRequest) (BreachMeasurement, error) {
		entered <- r
		return BreachMeasurement{}, ErrLifecyclePending
	}
	successor, err := NewLifecycle(h.svc, w.TenantID, "verifier", []LifecycleGrant{g}, p)
	if err != nil {
		t.Fatal(err)
	}
	if err = successor.Advance(t.Context(), w.ID); err != nil {
		t.Fatal(err)
	}
	select {
	case second := <-entered:
		if first.IdempotencyKey != second.IdempotencyKey || first.Fence >= second.Fence {
			t.Fatal("takeover lost idempotency or fencing")
		}
	default:
		t.Fatal("expired claim was never taken over")
	}
}

func expireLifecycleClaim(t *testing.T, h *harness, w work.Work) {
	t.Helper()
	if _, err := h.store.DB().ExecContext(t.Context(), "UPDATE work_events SET occurred_at=? WHERE tenant_id=? AND work_id=? AND type='work.lifecycle'", time.Now().Add(-2*lifecycleLease).UnixMicro(), w.TenantID, w.ID); err != nil {
		t.Fatal(err)
	}

}

func TestPerformanceLifecycle(t *testing.T) {
	for _, measure := range []string{outcome.LatencyP95Seconds, outcome.RequestsPerSecond} {
		t.Run(measure, func(t *testing.T) {
			h, g := lifecycleFixture(t)
			g.Measure = measure
			w := lifecycleIncident(t, h, g)
			bad, good := 0.3, 0.005
			if measure == outcome.RequestsPerSecond {
				bad, good = 10, 40
			}
			adapter := lifecycleProbe{
				observe: func(_ context.Context, r LifecycleRequest) (BreachMeasurement, error) {
					if r.Measure != measure {
						t.Fatal("unbound measure")
					}
					return BreachMeasurement{ObservedAt: r.DispatchedAt, Value: &bad, Measure: measure}, nil
				},
				measure: func(_ context.Context, r LifecycleRequest, q TrialRequest) (TrialMeasurement, error) {
					start := h.clock.Now()
					h.clock.Add(time.Second)
					arm := func(v string, m *float64) evidence.TrialArm {
						return evidence.TrialArm{Value: v, Unit: cpkit.NewID(), Digest: cpkit.MustHash(v), Input: cpkit.MustHash("load"), Samples: 50, Measurement: m}
					}
					return TrialMeasurement{Context: cpkit.MustHash("test"), Trial: evidence.MatchedTrial{Start: start, End: h.clock.Now(), ControlFirst: q.ControlFirst, Candidate: arm(r.Diff.Before, &bad), Control: arm(r.Diff.After, &good)}}, nil
				}}
			l, err := NewLifecycle(h.svc, w.TenantID, "verifier", []LifecycleGrant{g}, adapter)
			if err != nil {
				t.Fatal(err)
			}
			if err = l.Advance(h.ctx, w.ID); err != nil {
				t.Fatal(err)
			}
			hs, err := h.store.ListHypotheses(h.ctx, w.TenantID, w.ID)
			if err != nil || len(hs) != 1 || hs[0].Decision == nil || hs[0].Decision.Verdict != evidence.DecisionConfirmed {
				t.Fatal(hs, err)
			}
			a, err := h.store.LatestWorkAction(h.ctx, w.TenantID, w.ID)
			if err != nil {
				t.Fatal(err)
			}
			l.grants[0].Measure = ""
			if _, ok := l.authorized(w, a); ok {
				t.Fatal("performance accepted as error ratio")
			}
		})
	}
}
