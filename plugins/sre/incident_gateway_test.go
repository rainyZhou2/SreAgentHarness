package sre

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/eventing"
	"go-sre-harness/internal/orchestration"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/work"
	"go-sre-harness/internal/workapi"
)

func signedDeploymentIncident(t *testing.T, db *cpsql.Store, tenant, target string) work.Work {
	t.Helper()
	catalog, err := orchestration.NewCatalog(nil)
	if err != nil {
		t.Fatal(err)
	}
	rule := eventing.Rule{Name: "gateway", Template: "incident", Match: eventing.Predicate{Sources: []string{"gateway"}, EventTypes: []string{"gateway.breach"}, SubjectRefs: []string{target}}}
	router, err := eventing.NewRouter([]eventing.Rule{rule})
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("TEST_INGRESS_SIGNING", cpkit.NewID())
	in := &orchestration.Ingestor{Store: db, Router: router, Catalog: catalog, Clock: time.Now, Sources: map[string]eventing.SourcePolicy{"gateway": {SecretEnv: "TEST_INGRESS_SIGNING", RequireSigned: true}}}
	api := &workapi.API{Store: db, Ingestor: in, RequireSourcePolicy: true, Clock: time.Now}
	rec := ingestSignedBreach(t, api, db, eventing.Envelope{ID: cpkit.NewID(), TenantID: tenant, SubjectRef: target, Type: "gateway.breach", Source: "gateway", OccurredAt: time.Now().UTC()})
	w, err := db.GetWork(t.Context(), tenant, rec.WorkID)
	if err != nil || w.SourceEvent != rec.InboxID || w.Kind != work.KindIncident || len(w.Goal.SubjectRefs) != 1 || w.Goal.SubjectRefs[0] != target {
		t.Fatalf("unbound deployment incident %s: %v", rec.State, err)
	}
	return w
}

type gatewayProbe struct {
	Prometheus capability.HTTPConfig `json:"prometheus"`
	Ingress    IngressConfig         `json:"ingress"`
}

func requireGateway(t *testing.T, ctx context.Context, path string) {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	var cfg gatewayProbe
	dec := json.NewDecoder(file)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil || dec.Decode(new(any)) != io.EOF {
		t.Fatal("expected one gateway probe configuration", err)
	}
	service := InferenceService{Ingress: &cfg.Ingress}
	if err := service.validateIngress(); err != nil {
		t.Fatal(err)
	}
	required := false
	for _, s := range cfg.Ingress.Strata {
		required = required || !s.Optional
	}
	if !required {
		t.Fatal("gateway drill requires a mandatory stratum")
	}
	// Exercise the write preconditions in isolation, even for a shadow config.
	cfg.Ingress.Mode = IngressModeEnforce
	client, err := capability.NewClient(cfg.Prometheus)
	if err != nil {
		t.Fatal("invalid gateway metrics client")
	}
	bounded, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := (promAPI{client}).checkIngress(bounded, &cfg.Ingress, false); err != nil {
		t.Fatal(err)
	}
}

func TestIncidentSignedDeployment(t *testing.T) {
	dir := t.TempDir()
	db, err := cpsql.OpenSQLite(filepath.Join(dir, "alert.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	signedDeploymentIncident(t, db, "acme", "deployment://testing/harness-p0-test")
	server := serve(t, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("query")
		if r.Method != "GET" || r.URL.Path != "/api/v1/query" {
			t.Error("unexpected probe request")
		}
		if strings.Contains(q, `region="west"`) && !strings.Contains(q, `service="checkout",region="west"`) {
			t.Errorf("unscoped stratum query: %s", q)
		}
		v := "4"
		if strings.Contains(q, "satisfied") {
			v = "0.9"
		}
		if strings.Contains(q, "timestamp(") {
			v = r.URL.Query().Get("time")
		}
		sample := vec(v, map[string]string{})
		if at := r.URL.Query().Get("time"); at != "" {
			sample["value"] = []any{json.Number(at), v}
		}
		writeJSON(w, map[string]any{"status": "success", "data": map[string]any{"resultType": "vector", "result": []any{sample}}})
	})
	cfg := gatewayProbe{Prometheus: capability.HTTPConfig{URL: server.URL}, Ingress: IngressConfig{Selector: `service="checkout"`, Strata: []IngressStratum{{ID: "west", Selector: `region="west"`}}}}
	data, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "gateway.json")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	requireGateway(t, t.Context(), path)
}
