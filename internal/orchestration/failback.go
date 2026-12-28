package orchestration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/evidence"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/work"
	"go-sre-harness/internal/world"
)

func failbackWindowOpen(spec *work.VerifySpec, start, now time.Time) bool {
	if spec == nil || start.IsZero() || now.Before(start) {
		return false
	}
	elapsed := now.Sub(start)
	return elapsed < 10*time.Minute && (spec.Timeout <= 0 || elapsed < spec.Timeout.D())
}

type FailbackSample struct {
	ActionID   string               `json:"action_id"`
	IntentHash string               `json:"intent_hash"`
	Subject    string               `json:"subject"`
	Target     string               `json:"target"`
	TargetUID  string               `json:"target_uid"`
	Version    string               `json:"version"`
	Diff       action.FieldDiff     `json:"diff"`
	Baseline   evidence.RouteWindow `json:"baseline"`
	Replay     evidence.RouteWindow `json:"replay"`
	Return     evidence.RouteWindow `json:"return"`
}

func (s FailbackSample) matches(w work.Work, a action.Record) bool {
	return w.Template.RequireFailback && w.Status == work.StatusVerifying && w.Goal.Success != nil &&
		w.Goal.Labels["source_work"] != "" && w.Goal.Labels["improvement"] == "true" &&
		s.Subject != "" && slices.Contains(w.Goal.SubjectRefs, s.Subject) && slices.Contains(w.Goal.SubjectRefs, s.Target) && s.boundAction(w, a)
}

func (s FailbackSample) boundAction(w work.Work, a action.Record) bool {
	return w.TenantID != "" && a.TenantID == w.TenantID && w.ID != "" && w.ID == a.WorkID && a.Generation == w.Generation &&
		a.State == action.StateVerified && !a.DryRun && !a.UpdatedAt.IsZero() && a.CompensatesID == "" &&
		s.ActionID != "" && a.ID == s.ActionID && s.IntentHash != "" && a.IntentHash == s.IntentHash &&
		s.Target != "" && a.TargetRef == s.Target && s.TargetUID != "" && a.TargetUID == s.TargetUID && s.verifiedChange(a)
}

func (s FailbackSample) verifiedChange(a action.Record) bool {
	return a.Preflight != nil && a.Preflight.Allowed && a.Preflight.Preview != nil && len(a.Preflight.Preview.Diffs) == 1 &&
		a.Preflight.Preview.Diffs[0] == s.Diff && s.Diff.Field != "" && s.Diff.Before != s.Diff.After &&
		a.Inspect != nil && !a.Inspect.ExternalPending && a.Inspect.Applied != nil && *a.Inspect.Applied &&
		a.Inspect.Ready != nil && *a.Inspect.Ready && s.Version != "" && s.Version == a.Inspect.ObservedVersion && s.Version != a.TargetVersion
}

func FailbackFact(w work.Work, a action.Record, s FailbackSample, now time.Time) (world.Fact, error) {
	b, p, r := s.Baseline, s.Replay, s.Return
	if !s.matches(w, a) || !b.Valid() || !p.Valid() || !r.Valid() || b.Start.Before(a.UpdatedAt) || p.Start.Before(b.End) || r.Start.Before(p.End) || r.End.After(now) || now.Sub(b.Start) > 10*time.Minute {
		return world.Fact{}, fmt.Errorf("%w: missing or inconsistent failback evidence", work.ErrInvalid)
	}
	var st stageState
	if len(w.StageState) > 0 {
		stage, ok := w.CurrentStage()
		if !ok || stage.Type != work.StageVerify || json.Unmarshal(w.StageState, &st) != nil || st.StageID != stage.ID || st.Generation != w.Generation || st.StartedAt.IsZero() || (st.VerificationID != "" && b.Start.Before(st.StartedAt)) {
			return world.Fact{}, fmt.Errorf("%w: failback evidence does not match current verification", work.ErrInvalid)
		}
	}
	for _, o := range w.Goal.Success.AllOf {
		if o.ID != work.FailbackObjectiveID || o.TargetRef != s.Subject || o.Optional || o.Kind != outcome.KindState || o.State == nil || !strings.HasPrefix(o.State.Predicate, "failback_") || o.State.Equals != "passed" || o.Freshness <= 0 || now.Sub(r.End) > o.Freshness.D() {
			continue
		}
		ref, err := cpkit.Hash(s)
		if err != nil {
			return world.Fact{}, fmt.Errorf("%w: invalid failback receipt", work.ErrInvalid)
		}
		value := "failed"
		if b.PrimaryHealthy() && p.Protected() && r.PrimaryHealthy() {
			value = "passed"
		}
		return world.Fact{TenantID: w.TenantID, SubjectRef: s.Subject, Predicate: verificationPredicate(o.State.Predicate, a, st.VerificationID), Value: value, Source: "failback-probe", TrustTier: world.TrustFirstParty, ObservedAt: r.End, ValidFrom: r.End, EvidenceRef: ref}, nil
	}
	return world.Fact{}, fmt.Errorf("%w: missing or stale failback objective", work.ErrInvalid)
}

// RecordFailback is the ingestion boundary for trusted traffic observers.
// Callers never supply a verdict, a tenant-scoped goal or an action state.
func (e *Service) RecordFailback(ctx context.Context, tenant, workID string, s FailbackSample) (world.Fact, error) {
	var zero world.Fact
	if e.Store == nil || tenant == "" || workID == "" || s.ActionID == "" {
		return zero, work.ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	w, err := e.Store.GetWork(ctx, tenant, workID)
	if err != nil {
		return zero, err
	}
	a, err := e.Store.LatestWorkAction(ctx, tenant, workID)
	if err != nil {
		return zero, err
	}
	if a.ID != s.ActionID {
		return zero, fmt.Errorf("%w: latest corrective action required", work.ErrInvalid)
	}

	if _, err = e.CorrectionProof(ctx, w, a); err != nil {
		return zero, err
	}
	fact, err := FailbackFact(w, a, s, e.Clock.Now().UTC())
	if err != nil {
		return zero, err
	}
	recorded, _, err := e.Store.AssertFact(ctx, fact)
	return recorded, err
}

const receiptPrefix = "receipt.failback."

func ReservedReceipt(predicate string) bool {
	return strings.HasPrefix(predicate, receiptPrefix)
}

func receiptPredicate(predicate string, a action.Record) string {
	return receiptPrefix + cpkit.MustHash([]string{predicate, a.TenantID, a.WorkID, fmt.Sprint(a.Generation), a.ID, a.IntentHash})[7:]
}

func verificationPredicate(predicate string, a action.Record, id string) string {
	if id != "" {
		predicate = cpkit.MustHash([]string{predicate, id})
	}
	return receiptPredicate(predicate, a)
}

func verifiedCorrection(w work.Work, a action.Record) bool {
	return w.ID == a.WorkID && w.TenantID == a.TenantID && a.Generation == w.Generation && a.State == action.StateVerified && !a.DryRun && a.CompensatesID == ""
}

type failbackFacts struct {
	verificationID string
	source         outcome.StateSource
	action         action.Record
}

func (d *driver) failbackReader(ctx context.Context, source outcome.StateSource, verificationID string) (failbackFacts, error) {
	w := d.w
	a, err := d.o.Store.LatestWorkAction(ctx, w.TenantID, w.ID)
	if err != nil && !errors.Is(err, action.ErrNotFound) {
		return failbackFacts{}, err
	}
	if !verifiedCorrection(w, a) {
		a = action.Record{}
	}
	return failbackFacts{source: source, action: a, verificationID: verificationID}, nil
}

func (f failbackFacts) CurrentFact(ctx context.Context, tenant, subject, predicate string, at time.Time) (outcome.FactValue, bool, error) {
	if f.source == nil {
		return outcome.FactValue{}, false, nil
	}
	if strings.HasPrefix(predicate, "failback_") {
		if f.action.ID == "" || f.action.TenantID != tenant {
			return outcome.FactValue{}, false, nil
		}
		predicate = verificationPredicate(predicate, f.action, f.verificationID)
	}
	return f.source.CurrentFact(ctx, tenant, subject, predicate, at)
}
