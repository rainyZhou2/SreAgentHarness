package workengine

import (
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"go-sre-harness/internal/api"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/eventing"
	"go-sre-harness/internal/localstore"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/work"
)

const cartGoal = `{"key":{"tenant_id":"shop","template_id":"incident","subject":"service://prod/cart"},
"success":{"all_of":[{"id":"ready","kind":"state","state":{"predicate":"ready","equals":"yes"},"freshness":"30s"}]}}`

func TestConfiguredServiceGoalRouting(t *testing.T) {
	kernel, err := localstore.Open(filepath.Join(t.TempDir(), "kernel.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer kernel.Close()
	store, err := cpsql.OpenSharedSQLite(t.Context(), kernel.SQLite())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	build := func(goals ...work.EventGoal) (*Engine, error) {
		blob, err := json.Marshal(map[string]any{"event_goals": goals})
		if err != nil {
			t.Fatal(err)
		}
		var cfg Config
		if err := json.Unmarshal(blob, &cfg); err != nil {
			t.Fatal(err)
		}
		cfg.CorrelationRules = []eventing.Rule{{Name: "shop", Match: eventing.Predicate{Sources: []string{"gateway"}, EventTypes: []string{"alert.firing"}}, Template: "incident", Key: "subject"}}
		return New(Options{Store: store, SharedActivation: kernel.AuthorizedActivation(store.CheckSharedActivation), Server: &api.Server{Store: kernel}, Flags: Flags{}, Config: cfg})
	}
	newGoal := func() work.EventGoal {
		var goal work.EventGoal
		if err := json.Unmarshal([]byte(cartGoal), &goal); err != nil {
			t.Fatal(err)
		}
		return goal
	}
	eng, err := build(newGoal())
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		tenant, subject string
		bound           bool
	}{
		{"shop", "service://prod/cart", true}, {"shop", "service://dev/cart", false}, {"other", "service://prod/cart", false},
	} {
		now := time.Now().UTC()
		rec, _, err := eng.Ingestor.Ingest(t.Context(), eventing.Envelope{TenantID: tc.tenant, ID: "signal-" + filepath.Base(filepath.Dir(tc.subject)), Source: "gateway", Type: "alert.firing", SubjectRef: tc.subject, OccurredAt: now, ObservedAt: now, Confidence: 1})
		if err != nil || rec.WorkID == "" {
			t.Fatalf("ingest %v: %v", rec, err)
		}
		w, err := store.GetWork(t.Context(), tc.tenant, rec.WorkID)
		if err != nil {
			t.Fatal(err)
		}
		if (w.Goal.Success != nil) != tc.bound || tc.bound && w.Goal.Success.AllOf[0].ID != "ready" {
			t.Errorf("%+v got goal %+v", tc, w.Goal.Success)
		}
	}
	if _, err := build(newGoal(), newGoal()); err == nil {
		t.Error("duplicate accepted")
	}
	for name, mutate := range map[string]func(*work.EventGoal){
		"unavailable source": func(g *work.EventGoal) {
			g.Success.AllOf[0] = outcome.Objective{ID: "errors", Kind: outcome.KindMetric, Window: cpkit.Duration(time.Minute), Metric: &outcome.MetricExpr{Source: "missing", Query: "errors", Operator: "<", Threshold: 1}}
		},
		"tenant":   func(g *work.EventGoal) { g.Key.TenantID = "" },
		"wildcard": func(g *work.EventGoal) { g.Key.Subject = "service://prod/*" },
		"template": func(g *work.EventGoal) { g.Key.TemplateID = "absent" },
		"empty":    func(g *work.EventGoal) { g.Success.AllOf = nil },
		"target":   func(g *work.EventGoal) { g.Success.AllOf[0].TargetRef = "service://other/shop" },
		"stage":    func(g *work.EventGoal) { g.StageID = "bad" },
	} {
		t.Run(name, func(t *testing.T) {
			g := newGoal()
			mutate(&g)
			if _, err := build(g); err == nil {
				t.Fatal("invalid service goal accepted")
			}
		})
	}
}
