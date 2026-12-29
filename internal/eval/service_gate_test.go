package eval_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"go-sre-harness/internal/artifact"
	"go-sre-harness/internal/cognitive"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/eval"
	"go-sre-harness/internal/localstore"
	"go-sre-harness/internal/profile"
	"go-sre-harness/internal/store/pg"
	"go-sre-harness/internal/tools"
	"go-sre-harness/migrations"
)

type cancelAfterStart struct {
	eval.Store
	cancel context.CancelFunc
	id     string
}

func (s *cancelAfterStart) StartEvalRun(ctx context.Context, tenant, dataset, profileID string, version int64, split, actor string) (string, error) {
	id, err := s.Store.StartEvalRun(ctx, tenant, dataset, profileID, version, split, actor)
	s.id = id
	s.cancel()
	return id, err
}

func TestCandidateEvaluationStorage(t *testing.T) {
	t.Run("SQLite", func(t *testing.T) {
		s, err := localstore.Open(filepath.Join(t.TempDir(), "test.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		checkCandidateGate(t, s)
	})
	t.Run("PostgreSQL", func(t *testing.T) {
		url := os.Getenv("HARNESS_PG_TEST_URL")
		if url == "" {
			t.Skip("HARNESS_PG_TEST_URL not set")
		}
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		pool, err := pgxpool.New(ctx, url)
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()
		if err := migrations.Apply(ctx, pool); err != nil {
			t.Fatal(err)
		}
		checkCandidateGate(t, pg.New(pool, pg.Config{}))
	})
}

func checkCandidateGate(t *testing.T, store eval.Store) {
	t.Helper()
	ctx := t.Context()
	tenant := uuid.NewString()
	s := eval.Service{Store: store, Registry: tools.NewRegistry(), Artifacts: artifact.NewMemory(), Factory: func(profile.Spec) (cognitive.Strategy, error) {
		return &cognitive.Scripted{Fn: func(cognitive.ReasoningInput) (domain.Decision, error) {
			return domain.Decision{Kind: domain.DecisionFinal, Answer: "unknown"}, nil
		}}, nil
	}}
	base, err := store.CreateProfileVersion(ctx, tenant, "p", json.RawMessage(`{"strategy":"llm","tools":["observe"]}`), "ACTIVE")
	if err != nil {
		t.Fatal(err)
	}
	c, err := s.Propose(ctx, tenant, "p", base, json.RawMessage(`{"effort":"high"}`), "test", "owner")
	if err != nil {
		t.Fatal(err)
	}
	ds, err := store.CreateDataset(ctx, tenant, "holdout", "owner")
	if err != nil {
		t.Fatal(err)
	}
	ref, _, err := s.Artifacts.Put(ctx, tenant, "eval-recording", []byte(`{"goal":"legacy"}`))
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = store.AddCase(ctx, tenant, ds.ID, eval.Case{Key: "a", Split: "holdout", Goal: "legacy", ServiceID: "a", Environment: "test", AllowedTools: []string{"observe"}, RecordingRef: ref, GroundTruth: eval.GroundTruth{RootCauseLabels: []string{"unknown"}}, OccurredAt: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = store.FreezeDataset(ctx, tenant, ds.ID); err != nil {
		t.Fatal(err)
	}
	got, g, err := s.EvaluateCandidate(ctx, tenant, c.ID, ds.ID, "owner")
	if err != nil || g.Pass || g.Verdict != eval.VerdictInconclusive || g.Base.N != 1 || g.Cand.Unscorable != 1 || got.Status != "GATE_FAILED" || got.EvaluationID == nil {
		t.Fatalf("candidate=%+v gate=%+v err=%v", got, g, err)
	}
	if _, err := s.Approve(ctx, tenant, c.ID, "reviewer"); !errors.Is(err, eval.ErrInvalid) {
		t.Fatalf("approval of inconclusive run: %v", err)
	}
	cancelled, stop := context.WithCancel(ctx)
	defer stop()
	wrapped := &cancelAfterStart{Store: store, cancel: stop}
	s.Store = wrapped
	if _, _, err = s.EvaluateCandidate(cancelled, tenant, c.ID, ds.ID, "owner"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	run, err := store.GetEvalRun(ctx, tenant, wrapped.id)
	if err != nil || run.Status != "FAILED" {
		t.Errorf("cancelled run %+v err=%v", run, err)
	}
	after, err := store.GetCandidate(ctx, tenant, c.ID)
	if err != nil || after.Status != got.Status {
		t.Errorf("stale status %q err=%v", after.Status, err)
	}
}
