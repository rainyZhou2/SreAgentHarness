package workengine

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/api"
	"go-sre-harness/internal/eventing"
	"go-sre-harness/internal/localstore"
	"go-sre-harness/internal/orchestration"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/plugin"
	"go-sre-harness/internal/store/cpsql"
)

func TestEngineRefusesUnreadableAppliedSchema(t *testing.T) {
	dir := t.TempDir()
	kernelStore, err := localstore.Open(filepath.Join(dir, "kernel.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer kernelStore.Close()
	store, err := cpsql.OpenSharedSQLite(t.Context(), kernelStore.SQLite())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	unavailable := errors.New("schema query failed")
	_, err = New(Options{Store: store, SharedActivation: kernelStore.AuthorizedActivation(store.CheckSharedActivation), Server: &api.Server{Store: kernelStore}, Flags: Flags{},
		Schema: func(context.Context) (string, error) { return "", unavailable }})
	if !errors.Is(err, unavailable) {
		t.Fatalf("expected startup to fail closed on schema read errors, got %v", err)
	}
}

type recoveryExtension struct {
	source string
}

func (recoveryExtension) Actions() []action.Executor                     { return nil }
func (recoveryExtension) MetricSources() map[string]outcome.MetricSource { return nil }
func (e recoveryExtension) SourceReconcilers() map[string]eventing.SourceReconciler {
	return map[string]eventing.SourceReconciler{e.source: sourceReconcilerStub{}}
}

type sourceReconcilerStub struct{}

func (sourceReconcilerStub) Reconcile(context.Context, eventing.SourceReconcileRequest) (eventing.SourceReconcilePage, error) {
	return eventing.SourceReconcilePage{}, nil
}

func TestSourceRecoveryAssembly(t *testing.T) {
	kernelStore, err := localstore.Open(filepath.Join(t.TempDir(), "kernel.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer kernelStore.Close()
	store, err := cpsql.OpenSharedSQLite(t.Context(), kernelStore.SQLite())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	newEngine := func(extensions ...recoveryExtension) (*Engine, error) {
		values := make([]plugin.WorkExtension, len(extensions))
		for i := range extensions {
			values[i] = extensions[i]
		}
		return New(Options{Store: store, SharedActivation: kernelStore.AuthorizedActivation(store.CheckSharedActivation), Server: &api.Server{Store: kernelStore}, Extensions: values,
			Flags: Flags{Actions: false}, Config: Config{RequireSourcePolicy: true, EventSources: map[string]eventing.SourcePolicy{
				"alerts":       {Tenants: []string{"t2", "t1"}},
				"disabled":     {Tenants: []string{"t1"}, Disabled: true},
				"webhook-only": {Tenants: []string{"t1"}},
			}}})
	}
	eng, err := newEngine(recoveryExtension{source: "alerts"})
	if err != nil {
		t.Fatal(err)
	}
	if !eng.API.RequireSourcePolicy {
		t.Fatal("source policy not enabled on HTTP API")
	}
	if eng.SourceRecovery == nil {
		t.Fatal("source recovery was not assembled")
	}
	want := []orchestration.SourceTarget{{TenantID: "t1", Source: "alerts"}, {TenantID: "t2", Source: "alerts"}}
	if len(eng.SourceRecovery.Targets) != len(want) {
		t.Fatalf("targets=%v", eng.SourceRecovery.Targets)
	}
	for i := range want {
		if eng.SourceRecovery.Targets[i] != want[i] {
			t.Fatalf("targets=%v", eng.SourceRecovery.Targets)
		}
	}
	if eng.SourceRecovery.Reconcilers["alerts"] == nil {
		t.Fatal("registered reconciler is missing")
	}
	_, err = newEngine(recoveryExtension{source: "alerts"}, recoveryExtension{source: "alerts"})
	if err == nil || !strings.Contains(err.Error(), "registered twice") {
		t.Fatalf("duplicate reconciler err=%v", err)
	}
}

func TestHistoryCoverageRequiresTheCurrentSourceAuthority(t *testing.T) {
	ctx := context.Background()
	store, err := cpsql.OpenSQLite(filepath.Join(t.TempDir(), "cp.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	now := time.Now().UTC().Truncate(time.Microsecond)
	store.Clock = func() time.Time { return now }
	const tenant, source, typ = "t1", "archive", "alert.firing"
	policies := map[string]eventing.SourcePolicy{
		source: {Tenants: []string{tenant}, EventTypes: []string{typ},
			History: &eventing.HistoryConfig{URL: "https://events.internal/history", TokenEnv: "EVENT_HISTORY_TOKEN"}},
	}
	r, err := newSourceRecovery(Options{Store: store, Config: Config{EventSources: policies}}, nil)
	if err != nil || r == nil || len(r.Targets) != 1 || r.Targets[0].Authority == "" {
		t.Fatalf("source recovery: %+v %v", r, err)
	}
	cp, claimed, err := store.ClaimSourceCheckpoint(ctx, tenant, source, "worker", now, time.Minute)
	if err != nil || !claimed {
		t.Fatalf("claim: %v %v", claimed, err)
	}
	if err := store.CommitSourceCoverage(ctx, cp, "closed", eventing.ClosedWindow{
		From: now.Add(-time.Minute), Through: now, Authority: r.Targets[0].Authority,
	}); err != nil {
		t.Fatal(err)
	}
	reader := newEventWindows(store, r.Targets, policies)
	q := eventing.WindowQuery{TenantID: tenant, EventType: typ, Sources: []string{source}, At: now,
		Window: time.Minute, Freshness: time.Minute}
	check := func(want bool) {
		t.Helper()
		result, err := reader.CountEventWindow(ctx, q)
		if err != nil || result.Complete != want {
			t.Fatalf("current source, complete=%v want=%v: %v", result.Complete, want, err)
		}
	}
	check(true)
	other := r.Targets[0]
	other.Authority = "old-endpoint"
	reader = newEventWindows(store, []orchestration.SourceTarget{other}, policies)
	check(false)
	reader = newEventWindows(store, nil, policies)
	check(false)
}

func TestEventSourceRequiresSigningKeyName(t *testing.T) {
	if err := (Config{EventSources: map[string]eventing.SourcePolicy{"am": {RequireSigned: true}}}).ValidateEventSources(); err == nil {
		t.Fatal("missing signing key name accepted")
	}
}
