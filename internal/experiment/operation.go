package experiment

import (
	"context"
	"encoding/json"
	"time"

	"go-sre-harness/internal/evidence"
	"go-sre-harness/internal/lifecyclehttp"
	"go-sre-harness/internal/orchestration"
	"go-sre-harness/internal/workengine"
)

type pairRequest struct {
	orchestration.LifecycleRequest
	Trial orchestration.TrialRequest `json:"trial"`
}

type observationRequest struct {
	Tenant      string `json:"tenant"`
	Subject     string `json:"subject"`
	WorkID      string `json:"work_id"`
	Environment string `json:"environment"`
}

type operation struct {
	fence int64
	body  any
	run   func(context.Context, json.RawMessage) (any, error)
}

func operationKey(r orchestration.LifecycleRequest, op string) string {
	return orchestration.LifecycleOperationKey(r.Tenant, r.WorkID, r.ActionID, r.IntentHash, op)
}

func (o *Observer) prepare(path, key string, raw []byte) (operation, error) {
	c := o.config
	var op operation
	if !digest.MatchString(key) {
		return op, errInvalid
	}
	switch path {
	case "observations":
		var q observationRequest
		if decode(raw, &q) != nil || q.Tenant != c.Tenant || q.Environment != c.Environment || q.Subject != c.Subject || !identifier.MatchString(q.WorkID) {
			return op, errInvalid
		}
		op.body = q
		op.run = func(ctx context.Context, _ json.RawMessage) (any, error) {
			b, err := o.observe(ctx, time.Now(), key)
			if err != nil {
				return nil, err
			}
			return map[string]any{"objective": c.Objective, "observation": b, "subject": c.Subject, "available_comparisons": []any{c.diff(0), c.diff(1)}}, nil
		}
		return op, nil
	case "review":
		var q lifecyclehttp.ReviewRequest
		if decode(raw, &q) != nil || q.Tenant != c.Tenant || q.Target != c.Target || q.TargetUID != c.TargetUID || q.Stage != c.ReviewStage || !identifier.MatchString(q.WorkID) || !identifier.MatchString(q.ActionID) || !identifier.MatchString(q.Version) || !digest.MatchString(q.IntentHash) || q.Diff != c.diff(0) && q.Diff != c.diff(1) {
			return op, errInvalid
		}
		op.body = q
		op.run = func(ctx context.Context, _ json.RawMessage) (any, error) { return o.review(ctx, q, key) }
		return op, nil
	}
	var q pairRequest
	if path == "measure" {
		if decode(raw, &q) != nil {
			return op, errInvalid
		}
	} else if decode(raw, &q.LifecycleRequest) != nil {
		return op, errInvalid
	}
	r := q.LifecycleRequest
	if r.Tenant != c.Tenant || r.Actor != c.Actor || r.Environment != c.Environment || r.Subject != c.Subject || r.Target != c.Target || r.TargetUID != c.TargetUID || r.Objective != c.Objective || r.Measure != c.Measure ||
		r.Generation < 1 || r.Fence < 1 || !identifier.MatchString(r.WorkID) || !identifier.MatchString(r.ActionID) || !identifier.MatchString(r.Version) || !digest.MatchString(r.IntentHash) || key != r.IdempotencyKey ||
		r.CreatedAt.IsZero() || r.DispatchedAt.Before(r.CreatedAt) || r.VerifiedAt.Before(r.DispatchedAt) || r.VerifiedAt.After(time.Now()) ||
		path != "replay" && (r.Diff != c.diff(0) || !r.VerificationStart.IsZero()) {
		return op, errInvalid
	}
	op.fence = r.Fence
	q.Fence = 0
	op.body = q
	switch path {
	case "breach":
		if key != operationKey(r, "observe") || r.Candidate != nil {
			return op, errInvalid
		}
		op.run = func(ctx context.Context, _ json.RawMessage) (any, error) {
			b, err := o.observe(ctx, r.DispatchedAt, key)
			if err != nil || b.ObservedAt.Before(r.CreatedAt) {
				return nil, errInvalid
			}
			return b, nil
		}
	case "measure":
		t := q.Trial
		expected := evidence.Intervention{Scope: evidence.DecisionScope{TenantID: r.Tenant, WorkID: r.WorkID, Generation: r.Generation}, ActionID: r.ActionID, Target: r.Target, Field: c.Field, Before: r.Diff.Before, After: r.Diff.After, VerifiedAt: r.VerifiedAt}
		if t.Intervention != expected {
			return op, errInvalid
		}
		unit := 0
		if t.ControlFirst {
			if key != operationKey(r, "pair-1") || r.Candidate == nil || *r.Candidate != c.diff(1) {
				return op, errInvalid
			}
			unit = 1
		} else if key != operationKey(r, "pair-0") || r.Candidate != nil {
			return op, errInvalid
		}
		op.run = func(ctx context.Context, _ json.RawMessage) (any, error) {
			pair, _, err := o.pair(ctx, 0, 1, unit, t.ControlFirst, true, c.Measure, key)
			return orchestration.TrialMeasurement{Context: o.hash, Trial: pair}, err
		}
	case "replay":
		if r.Diff != c.diff(1) || key != operationKey(r, "replay") || r.Candidate != nil || r.VerificationStart.Before(r.VerifiedAt) || r.VerificationStart.After(time.Now()) || time.Since(r.VerificationStart) >= 10*time.Minute {
			return op, errInvalid
		}
		op.run = func(ctx context.Context, prior json.RawMessage) (any, error) { return o.replay(ctx, r, prior) }
	default:
		return op, errInvalid
	}
	return op, nil
}

func (o *Observer) review(ctx context.Context, r lifecyclehttp.ReviewRequest, key string) (workengine.ReviewEvidence, error) {
	var v workengine.ReviewEvidence
	t := workengine.ReviewTrial{ActionID: r.ActionID, IntentHash: r.IntentHash, TargetUID: r.TargetUID, TargetVersion: r.Version, Diff: r.Diff}
	if r.Diff == o.config.diff(0) {
		pair, _, err := o.pair(ctx, 1, 0, 0, true, true, "", key)
		if err != nil {
			return v, err
		}
		t.Trial, t.Exposures = pair, pair.Control.Failures
	} else {
		prior, during, err := o.pair(ctx, 2, 1, 0, false, true, "", key)
		if err != nil {
			return v, err
		}
		pair, after, err := o.pair(ctx, 2, 1, 1, true, false, "", key)
		if err != nil {
			return v, err
		}
		t.Trial = pair
		t.Failback = &workengine.FailbackTrial{Target: r.Target, TargetUID: r.TargetUID, TargetVersion: r.Version, Diff: r.Diff, Impaired: prior, During: during, After: after}
	}
	data, err := json.Marshal(map[string]any{"context": o.hash, "objective": o.config.Objective, "subject": o.config.Subject, "trial": t})
	if err != nil {
		return v, err
	}
	return workengine.ReviewEvidence{ObservedAt: time.Now().UTC(), Data: data, Trial: &t}, nil
}
