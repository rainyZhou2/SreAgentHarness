package sre

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/capability"
)

type kubeRoundTrip func(*http.Request) (*http.Response, error)

func (f kubeRoundTrip) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

const deploymentSnapshot = `{"metadata":{"uid":"uid-1","resourceVersion":"r7","generation":7},"spec":{"replicas":3,"template":{"spec":{"containers":[{"name":"app","image":"checkout:v2"}]}}}}`

func actionKube(t *testing.T, dryRun bool, transport kubeRoundTrip) *kubernetes {
	t.Helper()
	k, err := newKubernetes(KubernetesConfig{HTTPConfig: capability.HTTPConfig{URL: "http://kube.test",
		HTTP: &http.Client{Transport: transport}}, Namespaces: []string{"prod"}, DryRun: &dryRun})
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func kubeResponse(status int, body string) (*http.Response, error) {
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}, nil
}

func TestDeploymentWritesAtomicallyTestProviderIdentityAndVersion(t *testing.T) {
	for _, test := range []struct {
		name, args, mutation string
		ops                  int
		executor             func(*kubernetes) action.Executor
	}{
		{"rollback", `{"to_image":"checkout:v1"}`, "/spec/template/spec/containers/0/image", 4, func(k *kubernetes) action.Executor { return &k8sRollback{k} }},
		{"scale", `{"replicas":4}`, "/spec/replicas", 5, func(k *kubernetes) action.Executor { return &k8sScale{k} }},
	} {
		t.Run(test.name, func(t *testing.T) {
			writes := 0
			k := actionKube(t, false, func(r *http.Request) (*http.Response, error) {
				if r.Method == http.MethodGet {
					return kubeResponse(http.StatusOK, deploymentSnapshot)
				}
				writes++
				var patch []struct {
					Op, Path string
					Value    any
				}
				if err := json.NewDecoder(r.Body).Decode(&patch); err != nil || r.Header.Get("Content-Type") != "application/json-patch+json" {
					t.Errorf("expected atomic JSON patch, got %q %v", r.Header.Get("Content-Type"), err)
				} else if len(patch) != test.ops || patch[0].Op != "test" || patch[0].Path != "/metadata/uid" || patch[0].Value != "uid-1" ||
					patch[1].Op != "test" || patch[1].Path != "/metadata/resourceVersion" || patch[1].Value != "r7" || patch[3].Path != test.mutation {
					t.Errorf("missing atomic preconditions or mutation in patch: %+v", patch)
				}
				return kubeResponse(http.StatusUnprocessableEntity, `{"message":"resourceVersion changed before patch"}`)
			})
			p := action.Plan{TargetRef: "deployment://prod/checkout", TargetUID: "uid-1", TargetVersion: "7", Args: json.RawMessage(test.args)}
			if _, err := test.executor(k).Execute(context.Background(), p, "k"); writes != 1 || !errors.Is(err, action.ErrNotApplied) {
				t.Fatalf("conflicting provider write: writes=%d err=%v", writes, err)
			}
			p.TargetUID = "approved-uid"
			if _, err := test.executor(k).Execute(context.Background(), p, "k"); writes != 1 || !errors.Is(err, action.ErrNotApplied) {
				t.Fatalf("recreated deployment should be rejected before PATCH: writes=%d err=%v", writes, err)
			}
		})
	}
}

func TestDeploymentDryRunReturnsTypedSimulation(t *testing.T) {
	writes := 0
	k := actionKube(t, true, func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodPatch {
			writes++
			if r.URL.Query().Get("dryRun") != "All" {
				t.Errorf("provider request lacked dry-run: %s", r.URL)
			}
		}
		return kubeResponse(http.StatusOK, deploymentSnapshot)
	})
	p := action.Plan{TargetRef: "deployment://prod/checkout", TargetUID: "uid-1", TargetVersion: "7", Args: json.RawMessage(`{"replicas":4}`)}
	if result, err := (&k8sScale{k}).Execute(context.Background(), p, "k"); writes != 1 || !errors.Is(err, action.ErrSimulated) || !json.Valid(result) {
		t.Fatalf("expected the provider simulation result, writes=%d body=%s err=%v", writes, result, err)
	}
}

func TestScaleInspectIgnoresEffectMarkerOnRecreatedDeployment(t *testing.T) {
	k := actionKube(t, false, func(*http.Request) (*http.Response, error) {
		return kubeResponse(http.StatusOK, `{"metadata":{"uid":"replacement","generation":8,"annotations":{"sre-harness.io/effect-key":"k"}},"spec":{"replicas":4}}`)
	})
	p := action.Plan{TargetRef: "deployment://prod/checkout", TargetUID: "uid-1", TargetVersion: "7", EffectKey: "k", Args: json.RawMessage(`{"replicas":4}`)}
	ins, err := (&k8sScale{k}).Inspect(context.Background(), p)
	if err != nil || ins.Applied != nil {
		t.Fatalf("a recreated deployment cannot settle the old effect: %+v %v", ins, err)
	}
}

func TestCordonRefusesRecreatedNode(t *testing.T) {
	writes := 0
	k := actionKube(t, false, func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodPatch {
			writes++
		}
		return kubeResponse(http.StatusOK, `{"metadata":{"uid":"replacement","resourceVersion":"9"}}`)
	})
	p := action.Plan{TargetRef: "node://gpu-node", TargetUID: "original"}
	if _, err := (&nodeCordon{k}).Execute(context.Background(), p, "k"); !errors.Is(err, action.ErrNotApplied) || writes != 0 {
		t.Fatalf("recreated node: writes=%d err=%v", writes, err)
	}
}
