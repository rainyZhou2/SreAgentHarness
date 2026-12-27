package workengine

import (
	"path/filepath"
	"testing"

	"go-sre-harness/internal/api"
	"go-sre-harness/internal/incident/duty"
	"go-sre-harness/internal/localstore"
	"go-sre-harness/internal/security"
	"go-sre-harness/internal/store/cpsql"
)

func TestIncidentRelayActivation(t *testing.T) {
	dir := t.TempDir()
	kernel, err := localstore.Open(filepath.Join(dir, "kernel.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer kernel.Close()
	store, err := cpsql.OpenSharedSQLite(t.Context(), kernel.SQLite())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	p := duty.Policy{Tenant: "t", Subject: "service://prod/checkout", AckSeconds: 10, HandoffSeconds: 60, UpdateSeconds: 600, EscalateTo: "pager", Levels: []duty.Level{{Name: "minor"}}, RelayURL: "https://relay.example/messages"}
	cfg := Config{IncidentPolicies: []duty.Policy{p}}
	for _, flags := range []Flags{{Engine: true}, {Engine: true, Actions: true, Shadow: true}, {Actions: true, ActionDryRun: true}, {Actions: true}} {
		engine, err := New(Options{Store: store, SharedActivation: kernel.AuthorizedActivation(store.CheckSharedActivation), ActionSecurity: &security.Service{Mode: security.ModeEnforce}, Server: &api.Server{Store: kernel}, Config: cfg, Flags: flags})
		if err != nil {
			t.Fatal(err)
		}
		enabled := flags.Actions && !flags.ActionDryRun && !flags.Shadow
		policy, ok := engine.API.Store.IncidentPolicies.Match(p.Tenant, []string{p.Subject})
		if !ok || (policy.RelayURL != "") != enabled || engine.Service.Store != engine.store || engine.Ingestor.Store != engine.store || len(store.IncidentPolicies) != 0 {
			t.Fatalf("policy leaked or misbound for %+v", flags)
		}
	}
	if _, err := New(Options{Store: store, SharedActivation: kernel.AuthorizedActivation(store.CheckSharedActivation), Server: &api.Server{Store: kernel}, Config: cfg, Flags: Flags{Actions: true}}); err == nil {
		t.Fatal("dispatch without an authorizer was enabled")
	}
	cfg.IncidentPolicies[0].RelayURL = "http://localhost/private"
	if _, err := cfg.DutyPolicies(); err == nil {
		t.Fatal("unsafe relay accepted")
	}
}
