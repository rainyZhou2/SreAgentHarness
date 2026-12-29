package capacity

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"go-sre-harness/pkg/sdk"
	"go-sre-harness/pkg/sdk/actiontest"
)

type faulty struct {
	*Sandbox
	mode actiontest.Fault
}

func (f *faulty) Execute(ctx context.Context, p sdk.ActionPlan, key string) (json.RawMessage, error) {
	if f.mode == actiontest.Refuse {
		return nil, sdk.ErrActionNotApplied
	}
	raw, err := f.Sandbox.Execute(ctx, p, key)
	if f.mode == actiontest.LoseResponse && err == nil {
		return nil, context.DeadlineExceeded
	}
	return raw, err
}

func (f *faulty) Inspect(ctx context.Context, p sdk.ActionPlan) (sdk.ActionInspection, error) {
	if f.mode == actiontest.Unreachable {
		return sdk.ActionInspection{}, context.DeadlineExceeded
	}
	return f.Sandbox.Inspect(ctx, p)
}

func newSandbox(t *testing.T) *Sandbox {
	t.Helper()
	s, err := New(t.Context(), Config{Tenant: "lab", Initial: 2, Limit: 4})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Stop(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return s
}

func plan() sdk.ActionPlan {
	p := sdk.ActionPlan{TenantID: "lab", WorkID: "work", ID: "action", ActionName: actionName, ActionVersion: "1", TargetRef: target, TargetUID: uid, TargetVersion: "1", Risk: sdk.RiskR1, Args: json.RawMessage(`{"replicas":3}`)}
	p.Seal()
	return p
}

func TestCertification(t *testing.T) {
	f := &faulty{}
	reset := func() { f.Sandbox = newSandbox(t) }
	reset()
	state := func() string {
		raw, err := f.Tool().Invoke(t.Context(), "", json.RawMessage(`{}`))
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	actiontest.Certify(t, actiontest.Case{Executor: f, Plan: plan, Reset: reset, State: state, Inject: func(m actiontest.Fault) { f.mode = m },
		Stale: func() {
			p := plan()
			p.ID = "another"
			p.WorkID = "different"
			p.Seal()
			if _, err := f.Sandbox.Execute(t.Context(), p, p.EffectKey); err != nil {
				t.Fatal(err)
			}
		},
		ViolateGuard: func() {
			if _, err := f.db.Exec("UPDATE pool SET ceiling=2"); err != nil {
				t.Fatal(err)
			}
		}})
}

func TestFencedTargetAndReceiptReplay(t *testing.T) {
	ctx := t.Context()
	s := newSandbox(t)
	p := plan()
	expires := time.Now().UTC().Add(time.Minute)
	permit := sdk.DispatchPermit{Region: "one", Epoch: 7, ExpiresAt: &expires, BuildSHA: "candidate", EvidenceDigest: "proof"}
	if err := s.Promote(ctx, permit); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Execute(ctx, p, p.EffectKey); !errors.Is(err, sdk.ErrActionNotApplied) {
		t.Fatal("direct write allowed")
	}
	old := permit
	old.Epoch--
	if _, err := s.ExecuteFenced(ctx, p, p.EffectKey, old); !errors.Is(err, sdk.ErrActionNotApplied) {
		t.Fatal("stale write allowed")
	}
	a, err := s.ExecuteFenced(ctx, p, p.EffectKey, permit)
	if err != nil {
		t.Fatal(err)
	}
	permit.Epoch++
	permit.Region = "two"
	if err = s.Promote(ctx, permit); err != nil {
		t.Fatal(err)
	}
	b, err := s.ExecuteFenced(ctx, p, p.EffectKey, permit)
	if err != nil || string(a) != string(b) {
		t.Fatal("receipt changed", err)
	}
	p.Args = json.RawMessage(`{"replicas":4}`)
	if _, err = s.ExecuteFenced(ctx, p, p.EffectKey, permit); !errors.Is(err, sdk.ErrActionNotApplied) {
		t.Fatal(err)
	}
	result, err := s.QueryRange(ctx, sdk.MetricQuery{TenantID: "lab", TargetRef: target, Query: "replicas", Start: time.Now().Add(-time.Minute), End: time.Now()})
	if err != nil || len(result.Samples) != 1 || result.Samples[0].V != 3 {
		t.Fatal(result, err)
	}
	if err = s.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Tool().Invoke(ctx, "", json.RawMessage(`{}`)); err == nil {
		t.Fatal("new work during drain")
	}
}
