package localstore

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/domain"
)

func TestSQLiteFencesDispatchedEffectsAcrossRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "kernel.db")
	ctx := t.Context()
	st, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	run, _, err := st.CreateRun(ctx, domain.CreateRunRequest{TenantID: "t", GoalRef: "g", GoalHash: "hash"})
	if err != nil {
		t.Fatal(err)
	}
	lease, err := st.ClaimStep(ctx, run.ID, "worker", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.PrepareEffect(ctx, lease, "prod/checkout"); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	target := action.EffectTargets("deployment://prod/checkout")
	open, err := st.KernelEffects(ctx, "t", target, true, 10)
	if err != nil || len(open) != 1 || !open[0].Open() || open[0].RunID != run.ID || open[0].StepID != lease.StepID {
		t.Fatalf("open effects: %+v %v", open, err)
	}
	if _, _, err := st.PrepareEffect(ctx, lease, "prod/checkout"); !errors.Is(err, domain.ErrUnknownEffect) {
		t.Fatalf("repeated dispatch: %v", err)
	}
	for _, q := range []struct{ tenant, target string }{{"other", "prod/checkout"}, {"t", "prod/search"}} {
		if got, err := st.KernelEffects(ctx, q.tenant, []string{q.target}, true, 10); err != nil || len(got) != 0 {
			t.Fatalf("effect leaked: %+v %v", got, err)
		}
	}
	if err := st.RecordEffectResult(ctx, lease, "prod/checkout", "result"); err != nil {
		t.Fatal(err)
	}
	if got, err := st.KernelEffects(ctx, "t", target, true, 10); err != nil || len(got) != 0 {
		t.Fatalf("confirmed effect still open: %+v %v", got, err)
	}
	if got, err := st.KernelEffects(ctx, "t", target, false, 10); err != nil || len(got) != 1 || got[0].State != "CONFIRMED" {
		t.Fatalf("missing history: %+v %v", got, err)
	}
}

func TestEffectKeyIsStableAndBoundToStep(t *testing.T) {
	st, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ctx := t.Context()
	var first domain.Lease
	for _, tenant := range []string{"one", "one", "two"} {
		run, _, err := st.CreateRun(ctx, domain.CreateRunRequest{TenantID: tenant, GoalRef: "g", GoalHash: "same"})
		if err != nil {
			t.Fatal(err)
		}
		l, err := st.ClaimStep(ctx, run.ID, "worker", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if l.IdempotencyKey == first.IdempotencyKey {
			t.Fatal("independent steps share a key")
		}
		if _, _, err := st.PrepareEffect(ctx, l, "target"); err != nil {
			t.Fatal(err)
		}
		if first.RunID == "" {
			first = l
		}
	}
	if err := st.RecordEffectResult(ctx, first, "other", "ok"); err == nil {
		t.Fatal("accepted different target")
	}
	if err := st.RecordEffectResult(ctx, first, "target", "ok"); err != nil {
		t.Fatal(err)
	}
	if err := st.CommitSuccess(ctx, first, domain.StepSuccess{OutputRef: "different", SideEffect: true}); !errors.Is(err, domain.ErrUnknownEffect) {
		t.Fatalf("changed recorded result: %v", err)
	}
	if err := st.CommitSuccess(ctx, first, domain.StepSuccess{OutputRef: "ok", SideEffect: true}); err != nil {
		t.Fatal(err)
	}
}
