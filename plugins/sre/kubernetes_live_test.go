//go:build integration

package sre

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/policy"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/work"
	"go-sre-harness/internal/world"
)

func kubeIntegrationHTTPClient(caFile string) (*http.Client, error) {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	if caFile != "" {
		cert, err := os.ReadFile(caFile)
		if err != nil {
			return nil, err
		}
		ca := x509.NewCertPool()
		if !ca.AppendCertsFromPEM(cert) {
			return nil, errors.New("Kubernetes test CA file has no certificate")
		}
		transport.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: ca}
	}
	return &http.Client{Transport: transport}, nil
}

func TestKubernetesDeploymentAgainstAPIServer(t *testing.T) {
	endpoint, namespace := os.Getenv("HARNESS_KUBE_TEST_URL"), os.Getenv("HARNESS_KUBE_TEST_NAMESPACE")
	if endpoint == "" || namespace == "" {
		t.Skip("HARNESS_KUBE_TEST_URL and HARNESS_KUBE_TEST_NAMESPACE are required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cfg := capability.HTTPConfig{URL: endpoint, TokenFile: os.Getenv("HARNESS_KUBE_TEST_TOKEN_FILE"),
		CAFile: os.Getenv("HARNESS_KUBE_TEST_CA_FILE")}
	base, err := capability.NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	// Reuse the same TLS configuration at the HTTP transport boundary.
	httpClient, err := kubeIntegrationHTTPClient(cfg.CAFile)
	if err != nil {
		t.Fatal(err)
	}
	for _, scenario := range []struct{ action, change string }{
		{"scale", "version"}, {"rollback", "uid"}, {"scale", "dry-run"}, {"rollback", "lost-reply"},
	} {
		t.Run(scenario.action+"/"+scenario.change, func(t *testing.T) {
			name := "harness-p0-" + cpkit.NewID()[:12]
			path := deploymentPath(namespace, name)
			create := func(ctx context.Context) (d k8sDeployment, err error) {
				err = base.Do(ctx, capability.Request{Method: http.MethodPost, Path: path[:len(path)-len(name)-1], Body: map[string]any{
					"apiVersion": "apps/v1", "kind": "Deployment", "metadata": map[string]string{"name": name},
					"spec": map[string]any{"replicas": 1, "selector": map[string]any{"matchLabels": map[string]string{"app": name}},
						"template": map[string]any{"metadata": map[string]any{"labels": map[string]string{"app": name}},
							"spec": map[string]any{"nodeSelector": map[string]string{"sre-harness.io/review": name},
								"containers": []map[string]string{{"name": "app", "image": "registry.k8s.io/pause:3.9"}}}}},
				}}, &d)
				return d, err
			}
			remove := func(ctx context.Context, uid string) error {
				return base.Do(ctx, capability.Request{Method: http.MethodDelete, Path: path,
					Body: map[string]any{"apiVersion": "v1", "kind": "DeleteOptions",
						"propagationPolicy": "Background", "preconditions": map[string]string{"uid": uid}}}, nil)
			}
			original, err := create(ctx)
			if err != nil {
				t.Fatal(err)
			}
			activeUID := original.Metadata.UID
			t.Cleanup(func() {
				cctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				if err := remove(cctx, activeUID); err != nil && !capability.IsStatus(err, http.StatusNotFound) {
					t.Error(err)
				}
			})
			writes := 0
			inject := kubeRoundTrip(func(r *http.Request) (*http.Response, error) {
				if r.Method != http.MethodPatch || r.URL.Path != path {
					return httpClient.Transport.RoundTrip(r)
				}
				writes++
				switch scenario.change {
				case "version":
					err := base.Do(r.Context(), capability.Request{Method: http.MethodPatch, Path: path,
						ContentType: "application/merge-patch+json", Body: []byte(`{"metadata":{"annotations":{"sre-harness.io/concurrent":"true"}}}`)}, nil)
					if err != nil {
						return nil, err
					}
				case "uid":
					if err := remove(r.Context(), activeUID); err != nil {
						return nil, err
					}
					replacement, err := create(r.Context())
					if err != nil {
						return nil, err
					}
					activeUID = replacement.Metadata.UID
				}
				resp, err := httpClient.Transport.RoundTrip(r)
				if err == nil && scenario.change == "lost-reply" && resp.StatusCode == http.StatusOK {
					_ = resp.Body.Close()
					return nil, io.ErrUnexpectedEOF
				}
				return resp, err
			})
			cfg := cfg
			cfg.HTTP = &http.Client{Transport: inject, Timeout: 15 * time.Second}
			dryRun := scenario.change == "dry-run"
			k, err := newKubernetes(KubernetesConfig{HTTPConfig: cfg, Namespaces: []string{namespace}, DryRun: &dryRun})
			if err != nil {
				t.Fatal(err)
			}
			var ex action.Executor = &k8sScale{k}
			args := json.RawMessage(`{"replicas":2}`)
			if scenario.action == "rollback" {
				ex, args = &k8sRollback{k}, json.RawMessage(`{"to_image":"registry.k8s.io/pause:3.10"}`)
			}
			p := action.Plan{TargetRef: "deployment://" + namespace + "/" + name, TargetUID: original.Metadata.UID,
				TargetVersion: strconv.FormatInt(original.Metadata.Generation, 10), EffectKey: "review-effect", Args: args}
			if scenario.change == "lost-reply" {
				p = recoverLiveKubeEffect(t, ctx, ex, p)
			} else {
				_, err = ex.Execute(ctx, p, p.EffectKey)
			}
			if writes != 1 {
				t.Fatalf("provider writes = %d, want 1: %v", writes, err)
			}
			d, readErr := k.k.deployment(ctx, namespace, name)
			if readErr != nil {
				t.Fatal(readErr)
			}
			switch scenario.change {
			case "lost-reply":
				ir, inspectErr := ex.Inspect(ctx, p)
				_, image := d.image("app")
				if inspectErr != nil || ir.Applied == nil || !*ir.Applied ||
					ir.Ready == nil || *ir.Ready || image != "registry.k8s.io/pause:3.10" || writes != 1 {
					t.Fatalf("lost response: err=%v inspect=%+v (%v) image=%q writes=%d", err, ir, inspectErr, image, writes)
				}
			case "dry-run":
				if !errors.Is(err, action.ErrSimulated) || d.replicas() != 1 || annotated(d.Metadata, p.EffectKey) {
					t.Fatalf("dry-run wrote state: err=%v deployment=%+v", err, d)
				}
			default:
				_, image := d.image("app")
				if !errors.Is(err, action.ErrNotApplied) || d.replicas() != 1 || image != "registry.k8s.io/pause:3.9" || annotated(d.Metadata, p.EffectKey) {
					t.Fatalf("stale request mutated the Deployment: err=%v deployment=%+v", err, d)
				}
			}
		})
	}
}

func recoverLiveKubeEffect(t *testing.T, ctx context.Context, ex action.Executor, p action.Plan) action.Plan {
	t.Helper()
	path := filepath.Join(t.TempDir(), "actions.db")
	open := func() *cpsql.Store {
		t.Helper()
		db, err := cpsql.OpenSQLite(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		return db
	}
	db := open()
	now := time.Now().UTC()
	reg := action.NewRegistry()
	if err := reg.Register(ex); err != nil {
		t.Fatal(err)
	}
	runtime := func(db *cpsql.Store) *action.Runtime {
		worldState := &world.Service{Store: db, Clock: func() time.Time { return now }}
		return &action.Runtime{Store: db, Registry: reg, Clock: func() time.Time { return now },
			World: worldState, Identity: action.WorldIdentity{World: worldState}, RequireEffectVerification: true,
			Policy: policy.Engine{Version: "integration", Environment: "staging"}}
	}
	const tenant = "real-apiserver"
	if _, err := db.UpsertEntity(ctx, world.Entity{TenantID: tenant, Ref: p.TargetRef, Kind: "deployment",
		Source: "kubernetes", Attributes: map[string]string{action.AttrUID: p.TargetUID}}, now); err != nil {
		t.Fatal(err)
	}
	for predicate, value := range map[string]string{"generation": p.TargetVersion, "image": "registry.k8s.io/pause:3.9"} {
		if _, _, err := db.AssertFact(ctx, world.Fact{TenantID: tenant, SubjectRef: p.TargetRef, Predicate: predicate, Value: value,
			Source: "kubernetes", TrustTier: world.TrustFirstParty, ObservedAt: now, ValidFrom: now}); err != nil {
			t.Fatal(err)
		}
	}
	var tmpl work.Template
	for _, candidate := range work.Builtin() {
		if candidate.ID == "incident" {
			tmpl = candidate
			break
		}
	}
	w, _, err := db.CreateWork(ctx, work.NewWork{TenantID: tenant, Title: "Recover interrupted deployment rollback",
		Kind: work.KindIncident, Template: tmpl, Goal: work.GoalSpec{Intent: "Roll back the deployment"},
		IdempotencyKey: cpkit.NewID(), Now: now})
	if err != nil {
		t.Fatal(err)
	}
	active := work.StatusActive
	if _, err := db.ApplyWork(ctx, work.Mutation{TenantID: tenant, WorkID: w.ID, Status: &active,
		ActorType: "system", ActorID: "review", Now: now}); err != nil {
		t.Fatal(err)
	}
	rt := runtime(db)
	rec, err := rt.Propose(ctx, action.ProposeRequest{TenantID: tenant, WorkID: w.ID, Generation: w.Generation,
		Name: ex.Descriptor().Name, Target: p.TargetRef, Args: p.Args, ProposedBy: "requester"})
	if err != nil || rec.State != action.StateWaitingApproval || rec.TargetUID != p.TargetUID {
		t.Fatalf("propose: state=%s uid=%s err=%v", rec.State, rec.TargetUID, err)
	}
	if approved, err := rt.Decide(ctx, tenant, rec.ID, "reviewer", "approve", rec.IntentHash, "", "requester"); err != nil ||
		approved.State != action.StateReady {
		t.Fatalf("approve: state=%s err=%v", approved.State, err)
	}
	if lost, err := rt.Execute(ctx, tenant, rec.ID); err != nil || lost.State != action.StateEffectUnknown {
		t.Fatalf("reply loss: state=%s err=%v", lost.State, err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = open()
	now = now.Add(2 * time.Minute)
	rt = runtime(db)
	if n, err := rt.RecoverStale(ctx, time.Minute, 10); err != nil || n != 1 {
		t.Fatalf("recover: count=%d err=%v", n, err)
	}
	if got, err := rt.VerifyEffect(ctx, tenant, rec.ID, now.Add(time.Minute)); err != nil || got.State != action.StateVerifying {
		t.Fatalf("deployment has not converged: state=%s err=%v", got.State, err)
	}
	return rec.Plan
}
