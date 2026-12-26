//go:build integration

package sre

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net"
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

const kubeAcceptanceImage = "registry.k8s.io/pause:3.10"

func kubeLiveConfig(t *testing.T) (string, capability.HTTPConfig) {
	t.Helper()
	endpoint, namespace := os.Getenv("HARNESS_KUBE_TEST_URL"), os.Getenv("HARNESS_KUBE_TEST_NAMESPACE")
	socket := os.Getenv("HARNESS_KUBE_TEST_SOCKET")
	if endpoint != "" && socket != "" {
		t.Fatal("set one of HARNESS_KUBE_TEST_URL and HARNESS_KUBE_TEST_SOCKET")
	}
	if namespace == "" || (endpoint == "" && socket == "") {
		const missing = "Kubernetes API endpoint and test namespace are required"
		if os.Getenv("HARNESS_KUBE_TEST_REQUIRED") == "1" {
			t.Fatal(missing)
		}
		t.Skip(missing)
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	cfg := capability.HTTPConfig{URL: endpoint, TokenFile: os.Getenv("HARNESS_KUBE_TEST_TOKEN_FILE"),
		CAFile: os.Getenv("HARNESS_KUBE_TEST_CA_FILE"), HTTP: &http.Client{Transport: transport, Timeout: 15 * time.Second}}
	if socket != "" {
		cfg.URL = "http://localhost"
		cfg.TokenFile, cfg.CAFile = "", ""
		transport.Proxy = nil
		dialer := net.Dialer{Timeout: 5 * time.Second}
		transport.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
			return dialer.DialContext(ctx, "unix", socket)
		}
	}
	if caFile := cfg.CAFile; caFile != "" {
		cert, err := os.ReadFile(caFile)
		if err != nil {
			t.Fatal(err)
		}
		ca := x509.NewCertPool()
		if !ca.AppendCertsFromPEM(cert) {
			t.Fatal("Kubernetes test CA file has no certificate")
		}
		transport.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: ca}
	}
	t.Cleanup(transport.CloseIdleConnections)
	return namespace, cfg
}

func TestKubernetesAcceptanceScopeAgainstAPIServer(t *testing.T) {
	if os.Getenv("HARNESS_KUBE_TEST_SOCKET") == "" {
		t.Skip("acceptance proxy scope requires the acceptance runner")
	}
	namespace, cfg := kubeLiveConfig(t)
	base, err := capability.NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	otherNamespace := "default"
	if namespace == otherNamespace {
		otherNamespace = "kube-system"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	for _, path := range []string{
		deploymentPath(namespace, "unrelated-workload"),
		deploymentPath(otherNamespace, "harness-p0-unrelated"),
		"/api/v1/namespaces/" + namespace + "/secrets",
	} {
		if err := base.Get(ctx, path, nil, nil); !capability.IsStatus(err, http.StatusForbidden) {
			t.Errorf("proxy must reject %s: %v", path, err)
		}
	}
}

func TestKubernetesDeploymentAgainstAPIServer(t *testing.T) {
	namespace, cfg := kubeLiveConfig(t)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	base, err := capability.NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	image, rollbackImage := os.Getenv("HARNESS_KUBE_TEST_IMAGE"), os.Getenv("HARNESS_KUBE_TEST_ROLLBACK_IMAGE")
	if image == "" {
		image = kubeAcceptanceImage
	}
	if rollbackImage == "" {
		rollbackImage = "registry.k8s.io/pause:3.9"
		if rollbackImage == image {
			rollbackImage = kubeAcceptanceImage
		}
	}
	if rollbackImage == image {
		t.Fatal("rollback acceptance requires a different image from the initial Deployment image")
	}
	convergence := os.Getenv("HARNESS_KUBE_TEST_CONVERGENCE") == "1"
	transport := cfg.HTTP.Transport
	for _, scenario := range []struct{ action, change string }{
		{"scale", "version"}, {"rollback", "uid"}, {"scale", "dry-run"}, {"rollback", "lost-reply"},
		{"scale", "controller-convergence"},
	} {
		t.Run(scenario.action+"/"+scenario.change, func(t *testing.T) {
			scheduled := scenario.change == "controller-convergence"
			if scheduled && !convergence {
				t.Skip("deployment convergence requires Pod scheduling")
			}
			name := "harness-p0-" + cpkit.NewID()
			collection := "/apis/apps/v1/namespaces/" + namespace + "/deployments"
			path := deploymentPath(namespace, name)
			create := func(ctx context.Context) (d k8sDeployment, err error) {
				err = base.Do(ctx, capability.Request{Method: http.MethodPost, Path: collection,
					Body: kubeAcceptanceDeployment(name, image, scheduled)}, &d)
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
					return transport.RoundTrip(r)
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
				resp, err := transport.RoundTrip(r)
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
			original = waitForDeploymentObserved(t, ctx, k.k, namespace, name, convergence, scheduled)
			if original.Metadata.UID != activeUID {
				t.Fatal("deployment was replaced during controller observation")
			}
			var ex action.Executor = &k8sScale{k}
			args := json.RawMessage(`{"replicas":2}`)
			if scenario.action == "rollback" {
				ex = &k8sRollback{k}
				args, err = json.Marshal(rollbackArgs{ToImage: rollbackImage})
				if err != nil {
					t.Fatal(err)
				}
			}
			p := action.Plan{TargetRef: "deployment://" + namespace + "/" + name, TargetUID: original.Metadata.UID,
				TargetVersion: strconv.FormatInt(original.Metadata.Generation, 10), EffectKey: "review-effect", Args: args}
			if scenario.change == "lost-reply" {
				p = recoverLiveKubeEffect(t, ctx, ex, p, image)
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
				_, observedImage := d.image("app")
				if inspectErr != nil || ir.Applied == nil || !*ir.Applied ||
					ir.Ready == nil || *ir.Ready || observedImage != rollbackImage || writes != 1 {
					t.Fatalf("lost response: err=%v inspect=%+v (%v) image=%q writes=%d", err, ir, inspectErr, observedImage, writes)
				}
			case "dry-run":
				if !errors.Is(err, action.ErrSimulated) || d.replicas() != 1 || annotated(d.Metadata, p.EffectKey) {
					t.Fatalf("dry-run wrote state: err=%v deployment=%+v", err, d)
				}
			case "controller-convergence":
				if err != nil {
					t.Fatal(err)
				}
				waitForVerifiedDeployment(t, ctx, ex, p)
			default:
				_, observedImage := d.image("app")
				if !errors.Is(err, action.ErrNotApplied) || d.replicas() != 1 || observedImage != image || annotated(d.Metadata, p.EffectKey) {
					t.Fatalf("stale request mutated the Deployment: err=%v deployment=%+v", err, d)
				}
			}
		})
	}
}

func kubeAcceptanceDeployment(name, image string, scheduled bool) map[string]any {
	labels := map[string]string{"app": name}
	pod := map[string]any{
		"automountServiceAccountToken": false,
		"securityContext": map[string]any{
			"runAsNonRoot":   true,
			"runAsUser":      65534,
			"seccompProfile": map[string]string{"type": "RuntimeDefault"},
		},
		"containers": []map[string]any{{"name": "app", "image": image, "securityContext": map[string]any{
			"allowPrivilegeEscalation": false,
			"capabilities":             map[string][]string{"drop": {"ALL"}},
		}}},
	}
	if !scheduled {
		pod["nodeSelector"] = map[string]string{"sre-harness.io/review": name}
	}
	return map[string]any{"apiVersion": "apps/v1", "kind": "Deployment", "metadata": map[string]string{"name": name},
		"spec": map[string]any{"replicas": 1, "selector": map[string]any{"matchLabels": labels},
			"template": map[string]any{"metadata": map[string]any{"labels": labels}, "spec": pod}}}
}

func waitForDeploymentObserved(t *testing.T, ctx context.Context, kube *kube, namespace, name string, requireController, ready bool) k8sDeployment {
	t.Helper()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var observationDeadline <-chan time.Time
	if !requireController {
		timer := time.NewTimer(2 * time.Second)
		defer timer.Stop()
		observationDeadline = timer.C
	}
	for {
		d, err := kube.deployment(ctx, namespace, name)
		if err != nil {
			t.Fatal(err)
		}
		if d.Status.ObservedGeneration >= d.Metadata.Generation && d.Status.UpdatedReplicas == d.replicas() &&
			(!ready || d.Status.AvailableReplicas >= d.replicas()) {
			return d
		}
		select {
		case <-ctx.Done():
			t.Fatalf("initial deployment failed to converge: %v", ctx.Err())
		case <-observationDeadline:
			return d
		case <-ticker.C:
		}
	}
}

func waitForVerifiedDeployment(t *testing.T, ctx context.Context, ex action.Executor, p action.Plan) {
	t.Helper()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		ir, err := ex.Inspect(ctx, p)
		if err != nil {
			t.Fatal(err)
		}
		if ir.Applied == nil || !*ir.Applied {
			t.Fatal("provider no longer reports the accepted scale effect")
		}
		if ir.Ready != nil && *ir.Ready {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("deployment failed to converge: %v", ctx.Err())
		case <-ticker.C:
		}
	}
}

func recoverLiveKubeEffect(t *testing.T, ctx context.Context, ex action.Executor, p action.Plan, previousImage string) action.Plan {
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
	for predicate, value := range map[string]string{"generation": p.TargetVersion, "image": previousImage} {
		if _, _, err := db.AssertFact(ctx, world.Fact{TenantID: tenant, SubjectRef: p.TargetRef, Predicate: predicate, Value: value,
			Source: "kubernetes", TrustTier: world.TrustFirstParty, ObservedAt: now, ValidFrom: now}); err != nil {
			t.Fatal(err)
		}
	}
	w := signedDeploymentIncident(t, db, tenant, p.TargetRef)
	active := work.StatusActive
	if _, err := db.ApplyWork(ctx, work.Mutation{TenantID: tenant, WorkID: w.ID, Status: &active,
		ActorType: "system", ActorID: "review", Now: now}); err != nil {
		t.Fatal(err)
	}
	gateway := os.Getenv("HARNESS_INCIDENT_GATEWAY")
	if gateway != "" {
		requireGateway(t, ctx, gateway)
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
	if gateway != "" {
		requireGateway(t, ctx, gateway)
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
	if gateway != "" {
		requireGateway(t, ctx, gateway)
		t.Log("incident gateway and deployment readback completed")
	}
	return rec.Plan
}

func TestIncidentGatewayProbe(t *testing.T) {
	path := os.Getenv("HARNESS_INCIDENT_GATEWAY")
	if path == "" {
		t.Skip("requires an explicit gateway configuration")
	}
	requireGateway(t, t.Context(), path)
}
