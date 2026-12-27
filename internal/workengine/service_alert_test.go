package workengine_test

import (
	"path/filepath"
	"testing"
	"time"

	"go-sre-harness/internal/api"
	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/eventing"
	"go-sre-harness/internal/localstore"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/plugin"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/work"
	"go-sre-harness/internal/workengine"
	"go-sre-harness/plugins/sre"
)

func TestServiceAlertBindsReleaseAndEvidence(t *testing.T) {
	const tenant, ref, deploy = "shop", "service://prod/cart", "deployment://prod/cart"
	ks, err := localstore.Open(filepath.Join(t.TempDir(), "kernel.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer ks.Close()
	st, err := cpsql.OpenSharedSQLite(t.Context(), ks.SQLite())
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	h := capability.HTTPConfig{URL: "https://telemetry.invalid"}
	pack, err := sre.Build(sre.Config{Tenant: tenant, Alertmanager: &sre.AlertmanagerConfig{}, Prometheus: &sre.PrometheusConfig{HTTPConfig: h, Queries: map[string]string{"traffic": `sum(up{service="${service}"})`}}, OTel: &sre.OTelConfig{HTTPConfig: h}}, capability.Options{})
	if err != nil {
		t.Fatal(err)
	}
	tpl := sre.ServiceReleaseIncidentTemplate()
	rule := eventing.Rule{Name: "cart-release", Group: "service-health", Key: "subject", Template: tpl.ID, Match: eventing.Predicate{Sources: []string{"alertmanager"}, EventTypes: []string{"alert.firing"}, SubjectRefs: []string{ref}}}
	build := func(source, query string, extra bool) (*workengine.Engine, error) {
		goal := work.EventGoal{Key: work.EventGoalKey{TenantID: tenant, Subject: ref, TemplateID: tpl.ID}, StageID: "mitigate", Targets: map[string]string{"deployment.rollback": deploy},
			Success: outcome.Spec{AllOf: []outcome.Objective{{ID: "traffic", Kind: outcome.KindMetric, Window: cpkit.Duration(time.Minute), Metric: &outcome.MetricExpr{Source: source, Query: query, Operator: ">"}}}}}
		if extra {
			goal.Targets["unlisted.action"] = deploy
		}
		return workengine.New(workengine.Options{Store: st, SharedActivation: ks.AuthorizedActivation(st.CheckSharedActivation), Server: &api.Server{Store: ks}, Flags: workengine.Flags{}, Extensions: []plugin.WorkExtension{pack}, Config: workengine.Config{Templates: []work.Template{tpl}, CorrelationRules: []eventing.Rule{rule}, EventGoals: []work.EventGoal{goal}}})
	}
	for _, source := range []string{"prometheus", "otel"} {
		if _, err := build(source, "unknown", false); err == nil {
			t.Errorf("%s: undeclared recovery query accepted", source)
		}
	}
	if _, err := build("prometheus", "traffic", true); err == nil {
		t.Error("ignored unknown action")
	}
	eng, err := build("prometheus", "traffic", false)
	if err != nil {
		t.Fatal(err)
	}
	normalize, ok := pack.Normalizer("alertmanager")
	if !ok {
		t.Fatal("missing normalizer")
	}
	events, err := normalize(t.Context(), tenant, nil, []byte(`{"version":"4","alerts":[{"status":"firing","labels":{"service":"cart","namespace":"prod","alertname":"Latency"}},{"status":"firing","labels":{"service":"cart","namespace":"prod","alertname":"Errors"}}]}`), time.Now())
	if err != nil || len(events) != 2 {
		t.Fatal(events, err)
	}
	var id string
	for _, event := range events {
		rec, fresh, err := eng.Ingestor.Ingest(t.Context(), event)
		if err != nil || !fresh || rec.WorkID == "" || id != "" && rec.WorkID != id {
			t.Fatal(rec, err)
		}
		id = rec.WorkID
	}
	w, err := st.GetWork(t.Context(), tenant, id)
	if err != nil || w.Template.ID != tpl.ID || w.Goal.Success == nil || w.Goal.Success.AllOf[0].TargetRef != ref {
		t.Fatalf("missing service goal: %+v %v", w.Goal, err)
	}
	idx, ok := w.Template.Index("mitigate")
	if !ok {
		t.Fatal("missing mitigation stage")
	}
	a := w.Template.Stages[idx].Action
	target, bound := a.ProposalTarget("deployment.rollback", ref, w.Goal.SubjectRefs)
	if !bound || target != deploy || len(a.Allowed) != 1 {
		t.Fatalf("wrong mitigation scope: %+v", a)
	}
}
