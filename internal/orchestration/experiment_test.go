package orchestration

import (
	"context"
	"errors"
	"testing"
	"time"

	"go-sre-harness/internal/evidence"
)

func TestMatchedExperiment(t *testing.T) {
	for i := range 5 {
		calls := 0
		ctx, cancel := context.WithCancel(t.Context())
		run := func(ctx context.Context, req TrialRequest) (TrialMeasurement, error) {
			if req.ControlFirst != (calls == 1) || req.Intervention.ActionID != "act" {
				t.Fatal(req)
			}
			calls++
			out := TrialMeasurement{Context: "fixed", Trial: evidence.MatchedTrial{ControlFirst: req.ControlFirst}}
			if i == 1 && calls == 2 {
				out.Context = "changed"
			}
			if i == 2 {
				out.Trial.ControlFirst = true
			}
			if i == 3 {
				cancel()
			}
			if i == 4 {
				return out, errors.New("source unavailable")
			}
			return out, nil
		}
		p, err := measureTrials(ctx, evidence.Intervention{ActionID: "act"}, run)
		cancel()
		if (err == nil) != (i == 0) || i == 0 && (calls != 2 || !p.Trials[1].ControlFirst) || i >= 2 && calls != 1 {
			t.Fatal(i, p, calls, err)
		}
	}
}

func TestCorrectionRequiresLiveProof(t *testing.T) {
	x := evidence.Hypothesis{Statement: "X", Category: evidence.CatRootCause}
	if _, ok := experimentFinding(x, evidence.DecisionScope{}, nil, time.Now()); ok {
		t.Fatal("unconfirmed")
	}
	now := time.Now().UTC()
	scope := evidence.DecisionScope{TenantID: "tenant", WorkID: "id", Generation: 1}
	rec := evidence.Record{TenantID: scope.TenantID, WorkID: scope.WorkID, SourceType: evidence.SourceExperiment, SourceRef: "experiment:1:a", TrustTier: "T1", Quality: evidence.QualityValid, Claims: []string{"sampled failure"}, CapturedAt: now, Kind: evidence.KindObservation, Relation: evidence.RelCausedBy}
	if err := rec.Normalize(now); err != nil {
		t.Fatal(err)
	}
	env := evidence.ResultEnvelope{RunID: rec.ID, Status: "COMPLETED", Hypotheses: []evidence.ResultHypothesis{{Statement: rec.Claims[0], Category: evidence.CatRootCause, Supports: []string{"evidence:" + rec.ID}}}}
	ledger := []evidence.Record{rec}
	_, hs, err := evidence.Adjudicate(scope, []evidence.ResultEnvelope{env}, ledger, now)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := experimentFinding(hs[0], scope, ledger, now); !ok {
		t.Fatal("confirmed")
	}
	scope.Generation++
	if _, ok := experimentFinding(hs[0], scope, ledger, now); ok {
		t.Fatal("stale")
	}
}
