package orchestration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/evidence"
	"go-sre-harness/internal/obs"
	"go-sre-harness/internal/security"
	"go-sre-harness/internal/work"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

const (
	lifecycleAttempt     = 75 * time.Second
	lifecycleLease       = 90 * time.Second
	lifecycleMaxAttempts = 3
	lifecycleMaxPolls    = 600
)

type lifecycleProgress struct {
	Phase        string             `json:"phase"`
	Operation    string             `json:"operation"`
	Key          string             `json:"idempotency_key"`
	Cause        string             `json:"cause,omitempty"`
	Generation   int                `json:"generation"`
	ActionID     string             `json:"action_id"`
	Delegation   string             `json:"delegation"`
	Attempt      int                `json:"attempt"`
	Polls        int                `json:"polls"`
	Next         time.Time          `json:"next,omitzero"`
	Breach       *BreachMeasurement `json:"breach,omitempty"`
	Trials       []TrialMeasurement `json:"trials,omitempty"`
	Claim        string             `json:"claim,omitempty"`
	CorrectionID string             `json:"correction_id,omitempty"`
	Sample       *FailbackSample    `json:"sample,omitempty"`
	FactID       string             `json:"fact_id,omitempty"`
	Verdict      string             `json:"verdict,omitempty"`
}

type lifecycleVisit struct {
	*Lifecycle
	w        work.Work
	a        action.Record
	grant    LifecycleGrant
	progress lifecycleProgress
	seq      int64
}

func (l *Lifecycle) Advance(ctx context.Context, id string) error {
	s := l.service
	ctx, cancel := context.WithTimeout(ctx, lifecycleLease)
	defer cancel()
	w, err := s.Store.GetWork(ctx, l.tenant, id)
	if err != nil {
		return err
	}
	a, err := s.Store.LatestWorkAction(ctx, l.tenant, id)
	if errors.Is(err, action.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	grant, ok := l.authorized(w, a)
	if !ok {
		return nil
	}
	cp, err := s.Store.LifecycleCheckpoint(ctx, l.tenant, id)
	if err != nil {
		return err
	}
	delegation := cpkit.MustHash([]string{l.tenant, l.actor, cpkit.MustHash(grant)})
	v := lifecycleVisit{Lifecycle: l, w: w, a: a, grant: grant, seq: cp.Seq}
	p := &v.progress
	if cp.Seq != 0 {
		if err := json.Unmarshal(cp.Payload, p); err != nil {
			return fmt.Errorf("load lifecycle checkpoint: %w", err)
		}
	}
	now := s.Clock.Now()
	if p.Generation != w.Generation {
		*p = lifecycleProgress{Generation: w.Generation, ActionID: a.ID, Delegation: delegation}
	} else {
		if cp.Closed || now.Before(p.Next) {
			return nil
		}
		if p.Delegation != delegation || p.ActionID != a.ID {
			return ErrLifecycleScope
		}
		if p.Phase == "running" && cp.Now.Before(cp.At.Add(lifecycleLease)) {
			return nil
		}
	}
	ctx, span := obs.Tracer().Start(ctx, "work.lifecycle", trace.WithAttributes(attribute.String("work_id", id), attribute.String("action_id", a.ID)))
	defer span.End()
	if p.Attempt >= lifecycleMaxAttempts || p.Polls >= lifecycleMaxPolls {
		return errors.Join(ErrLifecycleScope, v.save(ctx, "exhausted", true))
	}
	p.Next, p.Cause = time.Time{}, ""
	p.Attempt++
	p.Polls++
	if err = v.save(ctx, "running", false); err != nil {
		return err
	}
	opCtx, stop := context.WithTimeout(ctx, lifecycleAttempt)
	defer stop()
	opCtx = security.WithCaller(opCtx, security.Caller{TenantID: l.tenant, Subject: l.actor, WorkID: id, RunID: a.ID, Environment: grant.Environment})
	if w.Kind == work.KindIncident {
		err = v.experiment(opCtx)
	} else {
		err = v.failback(opCtx)
	}
	switch {
	case err == nil && w.Kind == work.KindIncident:
		return v.save(ctx, "correction_opened", true)
	case err == nil && p.Verdict == "failed":
		return v.save(ctx, "replay_failed", true)
	case err == nil || errors.Is(err, ErrLifecyclePending):
		p.Attempt = 0
		p.Next = s.Clock.Now().Add(time.Second)
		phase := "pending"
		if err == nil {
			phase = "observed"
		}
		return v.save(ctx, phase, false)
	case ctx.Err() != nil:
		return ctx.Err()
	}
	cause, retry := lifecycleFailure(err)
	p.Cause = cause
	if retry && p.Attempt < lifecycleMaxAttempts {
		delay := time.Second << p.Attempt
		if errors.Is(err, ErrLifecycleTransient) {
			// Keep the same operation identity across a short observer outage.
			delay = 15 * time.Second << p.Attempt
		}
		p.Next = s.Clock.Now().Add(delay/2 + rand.N(delay/2))
		return errors.Join(err, v.save(ctx, "retry", false))
	}
	return errors.Join(err, v.save(ctx, "blocked", true))
}

func lifecycleFailure(err error) (string, bool) {
	switch {
	case errors.Is(err, ErrLifecycleTransient):
		return "transient", true
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout", true
	case errors.Is(err, work.ErrVersionConflict):
		return "conflict", true
	case errors.Is(err, ErrOverloaded):
		return "overloaded", true
	case errors.Is(err, ErrLifecycleScope):
		return "scope", false
	case errors.Is(err, evidence.ErrInvalid), errors.Is(err, work.ErrInvalid):
		return "invalid", false
	default:
		return "observer", false
	}
}

func (v *lifecycleVisit) operation() string {
	switch {
	case v.w.Kind == work.KindRequest:
		return "replay"
	case v.progress.Breach == nil:
		return "observe"
	case len(v.progress.Trials) < 2:
		return fmt.Sprintf("pair-%d", len(v.progress.Trials))
	case v.progress.Claim == "":
		return "reproduction"
	default:
		return "correction"
	}
}

// LifecycleOperationKey is stable across retries and increasing fencing tokens.
func LifecycleOperationKey(tenant, workID, actionID, intentHash, op string) string {
	return cpkit.MustHash([]string{"lifecycle.v1", tenant, workID, actionID, intentHash, op})
}

func (v *lifecycleVisit) save(ctx context.Context, phase string, closed bool) error {
	p := &v.progress
	if phase == "running" {
		p.Operation = v.operation()
		p.Key = LifecycleOperationKey(v.tenant, v.w.ID, v.a.ID, v.a.IntentHash, p.Operation)
	}
	p.Phase = phase
	raw, err := json.Marshal(p)
	if err != nil {
		return err
	}
	// Outcome evaluations can advance the Work version while an observation runs.
	w, err := v.service.Store.GetWork(ctx, v.tenant, v.w.ID)
	if err != nil {
		return err
	}
	if w.Generation != v.w.Generation || w.Status != v.w.Status || w.Stage != v.w.Stage || w.GoalHash != v.w.GoalHash || !sameVerification(v.w, w) {
		return work.ErrVersionConflict
	}
	seq, err := v.service.Store.AppendLifecycle(ctx, w, v.a.ID, v.actor, v.seq, raw, closed)
	if err != nil {
		return err
	}
	v.seq = seq
	if m := v.service.Metrics; m != nil {
		m.lifecycle.Inc(phase)
	}
	return nil
}

func sameVerification(expected, actual work.Work) bool {
	if expected.Kind != work.KindRequest {
		return true
	}
	var prev, next stageState
	return json.Unmarshal(expected.StageState, &prev) == nil && json.Unmarshal(actual.StageState, &next) == nil && prev.VerificationID == next.VerificationID && prev.StartedAt.Equal(next.StartedAt)
}

func (v *lifecycleVisit) request() LifecycleRequest {
	a, w, g := v.a, v.w, v.grant
	return LifecycleRequest{Tenant: w.TenantID, Actor: v.actor, Environment: g.Environment, WorkID: w.ID, Generation: w.Generation,
		ActionID: a.ID, IntentHash: a.IntentHash, Subject: g.Subject, Target: a.TargetRef, TargetUID: a.TargetUID,
		Version: a.Inspect.ObservedVersion, Objective: g.Objective, Measure: g.Measure, Diff: a.Preflight.Preview.Diffs[0],
		CreatedAt: w.CreatedAt, DispatchedAt: *a.DispatchedAt, VerifiedAt: a.UpdatedAt, IdempotencyKey: v.progress.Key, Fence: v.seq}
}

func (v *lifecycleVisit) experiment(ctx context.Context) error {
	p, g, w := &v.progress, v.grant, v.w
	if p.Breach == nil {
		r := v.request()
		b, err := v.adapter.Observe(ctx, r)
		if err != nil {
			return err
		}
		if _, ok := experimentBreach(w, g.Objective, b); !ok || b.Measure != g.Measure || b.ObservedAt.Before(r.CreatedAt) || b.ObservedAt.After(r.DispatchedAt) {
			return evidence.ErrInvalid
		}
		p.Breach = &b
		if err = v.save(ctx, "running", false); err != nil {
			return err
		}
	}
	if p.Claim == "" {
		h, err := v.service.runExperiment(ctx, v.tenant, v.a.ID, g.Objective, *p.Breach, v.measure)
		if err != nil {
			return err
		}
		p.Claim = h.Key
		if err = v.save(ctx, "running", false); err != nil {
			return err
		}
	}
	goal := *w.Goal.Success
	goal.StableFor = max(goal.StableFor, g.StableFor)
	due := w.ClosedAt.Add(g.DueAfter.D())
	correction, err := v.service.OpenCorrection(ctx, v.tenant, w.ID, p.Claim, v.actor, Improvement{
		Title: "Prevent recurrence " + p.Claim, Why: "Evaluate evidence, alternatives, risks and rollback before proposing a preventive change. Verify live traffic before, during and after a replay, and check sustained business acceptance.",
		Owner: g.Owner, Due: &due, Template: g.CorrectionTemplate, Priority: "high", Risk: v.a.Risk, Success: &goal,
	})
	if err != nil {
		return err
	}
	p.CorrectionID = correction.ID
	return nil
}

// An observer on another node may finish slightly ahead of this clock.
// Wait outside the transaction and retain the original evidence timestamps.
func (s *Service) awaitObservation(ctx context.Context, end time.Time) error {
	const maxLead = 250 * time.Millisecond
	if err := ctx.Err(); err != nil {
		return err
	}
	lead := end.Sub(s.Clock.Now())
	if lead <= 0 {
		return nil
	}
	if lead > maxLead {
		return evidence.ErrInvalid
	}
	timer := time.NewTimer(lead)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		if s.Clock.Now().Before(end) {
			return evidence.ErrInvalid
		}
		return ctx.Err()
	}
}

func (v *lifecycleVisit) measure(ctx context.Context, t TrialRequest) (TrialMeasurement, error) {
	p := &v.progress
	i := 0
	if t.ControlFirst {
		i = 1
	}
	if i < len(p.Trials) {
		return p.Trials[i], v.service.awaitObservation(ctx, p.Trials[i].Trial.End)
	}
	r := v.request()
	if t.ControlFirst {
		g := v.grant
		r.Candidate = &action.FieldDiff{Field: g.Field, Before: g.IncidentAfter, After: g.CorrectionAfter}
	}
	m, err := v.adapter.Measure(ctx, r, t)
	if err != nil {
		return TrialMeasurement{}, err
	}
	data, err := json.Marshal(m)
	if err != nil || len(data) > 8<<10 || m.Trial.ControlFirst != t.ControlFirst {
		return TrialMeasurement{}, evidence.ErrInvalid
	}
	if err := v.service.awaitObservation(ctx, m.Trial.End); err != nil {
		return TrialMeasurement{}, err
	}
	p.Trials = append(p.Trials, m)
	return m, v.save(ctx, "running", false)
}

func (v *lifecycleVisit) failback(ctx context.Context) error {
	w, p := v.w, &v.progress
	var st stageState
	stage, ok := w.CurrentStage()
	if !ok || stage.Type != work.StageVerify || stage.Verify == nil || w.Stage != len(w.Template.Stages)-1 ||
		json.Unmarshal(w.StageState, &st) != nil || st.StageID != stage.ID || st.Generation != w.Generation || st.StartedAt.IsZero() || st.VerificationID != "" {
		return ErrLifecycleScope
	}
	now := v.service.Clock.Now()
	if !failbackWindowOpen(stage.Verify, st.StartedAt, now) {
		return ErrLifecycleScope
	}
	cp, err := v.service.Store.LifecycleCheckpoint(ctx, v.tenant, w.Goal.Labels["source_work"])
	if err != nil {
		return err
	}
	var parent lifecycleProgress
	if json.Unmarshal(cp.Payload, &parent) != nil || parent.Delegation != p.Delegation {
		return ErrLifecycleScope
	}
	if !cp.Closed && parent.Claim != "" {
		return ErrLifecyclePending
	}
	if !cp.Closed || parent.Phase != "correction_opened" || parent.CorrectionID != w.ID {
		return ErrLifecycleScope
	}
	if _, err = v.service.CorrectionProof(ctx, w, v.a); err != nil {
		return err
	}
	// A failed return already observed before a crash cannot be replaced
	// by a later healthy sample while recovering the fact write.
	if p.Sample != nil && p.Verdict == "failed" {
		return v.recordSample(ctx)
	}
	r := v.request()
	r.VerificationStart = st.StartedAt
	sample, err := v.adapter.Replay(ctx, r)
	if err != nil {
		return err
	}
	if sample.Baseline.Start.Before(st.StartedAt) {
		return evidence.ErrInvalid
	}
	if prior := p.Sample; prior != nil && (prior.Baseline != sample.Baseline || prior.Replay != sample.Replay || sample.Return.End.Before(prior.Return.End)) {
		return evidence.ErrInvalid
	}
	if err := v.service.awaitObservation(ctx, sample.Return.End); err != nil {
		return err
	}
	receipt, err := FailbackFact(w, v.a, sample, v.service.Clock.Now())
	if err != nil {
		return err
	}
	p.Sample, p.Verdict, p.FactID = &sample, receipt.Value, ""
	if err = v.save(ctx, "running", false); err != nil {
		return err
	}
	return v.recordSample(ctx)
}

func (v *lifecycleVisit) recordSample(ctx context.Context) error {
	p := &v.progress
	fact, err := v.service.RecordFailback(ctx, v.tenant, v.w.ID, *p.Sample)
	if err != nil {
		return err
	}
	p.FactID, p.Verdict = fact.ID, fact.Value
	return nil
}
