package kernel_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"go-sre-harness/internal/artifact"
	"go-sre-harness/internal/cognitive"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/kernel"
	"go-sre-harness/internal/localstore"
	"go-sre-harness/internal/policy"
	"go-sre-harness/internal/store/pg"
	"go-sre-harness/internal/tools"
	"go-sre-harness/migrations"
)

type quorumStore interface {
	kernel.StateStore
	kernel.FlowStore
	RegisterProfile(context.Context, string, string, int64, json.RawMessage) (bool, error)
	CreateRun(context.Context, domain.CreateRunRequest) (domain.Run, bool, error)
	GetRun(context.Context, string, string) (domain.Run, error)
}

func TestEarlyQuorumStore(t *testing.T) { withStores(t, runEarlyQuorum) }

func withStores(t *testing.T, test func(*testing.T, quorumStore)) {
	t.Run("local", func(t *testing.T) {
		st, err := localstore.Open(filepath.Join(t.TempDir(), "test.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		test(t, st)
	})
	t.Run("postgres", func(t *testing.T) {
		url := os.Getenv("HARNESS_PG_TEST_URL")
		if url == "" {
			t.Skip("HARNESS_PG_TEST_URL not set")
		}
		pool, err := pgxpool.New(t.Context(), url)
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()
		if err = migrations.Apply(t.Context(), pool); err != nil {
			t.Fatal(err)
		}
		test(t, pg.New(pool, pg.Config{}))
	})
}

func runEarlyQuorum(t *testing.T, st quorumStore) {
	ctx := t.Context()
	tenant := "quorum-" + uuid.NewString()
	a := artifact.NewMemory()
	goal, hash, err := a.Put(ctx, tenant, "goal", []byte(`{"goal":"private","inputs":{"service":"api","internal":"private"}}`))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = st.RegisterProfile(ctx, tenant, "auto", 1, []byte(`{"strategy":"llm","tools":["*"],"max_steps":10}`)); err != nil {
		t.Fatal(err)
	}
	raw := `{"entry":"fan","nodes":[{"id":"fan","type":"parallel","branches":["first","second","slow"],"input_refs":["inputs.service"],"budget":{"max_input_tokens":6000,"deadline_ms":12000},"branch_quorum":{"policy":"n_of_m","n":2,"required_branches":["first","second"],"completion":"early_read_only"},"next":[{"to":"done"}]},{"id":"first","type":"agent","role":"a"},{"id":"second","type":"agent","role":"b"},{"id":"slow","type":"agent","role":"c"},{"id":"done","type":"end","output":"${nodes.fan.output}"}]}`
	planner := &scriptedPlanner{flows: []string{raw}}
	agent := &scripted{decide: func(_ int, in cognitive.ReasoningInput) (domain.Decision, error) {
		if strings.Contains(in.Goal, "private") || in.Time == nil || !in.Time.ReadOnly {
			t.Errorf("scope or projection escaped: %s %+v", in.Goal, in.Time)
		}
		return finalDecision("healthy"), nil
	}}
	worker := kernel.NewWorker(kernel.Config{ID: "worker", Planner: planner, PlanApprovalMode: "never"}, st, a, agent, tools.NewRegistry(), policy.Engine{}, nil)
	run, _, err := st.CreateRun(ctx, domain.CreateRunRequest{TenantID: tenant, ProfileID: "auto", ProfileVersion: 1, GoalRef: goal, GoalHash: hash, IdempotencyKey: "first", InitiatorType: "user", InitialSteps: []domain.PlannedStep{{Kind: domain.StepPlan, Executor: "planner", InputRef: goal, InputHash: hash, Status: domain.StepPending}}})
	if err != nil {
		t.Fatal(err)
	}
	step := func(id string) {
		t.Helper()
		if err := worker.ExecuteOne(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	step(run.ID)
	step(run.ID)
	snap, err := st.LoadFlow(ctx, tenant, run.ID)
	if err != nil || len(snap.Nodes) != 3 {
		t.Fatalf("%+v %v", snap, err)
	}
	ids := map[string]string{}
	for _, n := range snap.Nodes {
		ids[n.NodeID] = n.ChildRunID
	}
	step(ids["first"])
	if err = worker.ExecuteOne(ctx, run.ID); !errors.Is(err, domain.ErrNoRunnableStep) {
		t.Fatalf("premature claim %v", err)
	}
	step(ids["second"])
	step(run.ID)
	parent, err := st.GetRun(ctx, tenant, run.ID)
	if err != nil || parent.Status != domain.RunCompleted {
		t.Fatalf("parent %+v %v", parent, err)
	}
	child, err := st.GetRun(ctx, tenant, ids["slow"])
	if err != nil || child.Status != domain.RunCancelled {
		t.Fatalf("slow %+v %v", child, err)
	}
	if _, err = st.ClaimStep(ctx, ids["slow"], "late", time.Minute); !errors.Is(err, domain.ErrNoRunnableStep) {
		t.Fatalf("cancelled child claimed %v", err)
	}
}
