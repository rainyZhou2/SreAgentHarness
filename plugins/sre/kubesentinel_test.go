package sre

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/capability"
)

func TestKubeSentinelDelegatedScaleOutAndSingleWriterGuard(t *testing.T) {
	var mu sync.Mutex
	depReplicas := int32(3)
	depGen := int64(7)
	depUID := "dep-uid-1"
	depAnnotations := map[string]string{replicaOwner: kubeSentinelManager}
	depManagers := []map[string]string{{"manager": kubeSentinelManager, "subresource": "scale"}}
	hpaItems := `[]`

	var storedReq *sentinelActionRequest
	directPatchCount := 0
	postCount := 0
	autoApplyOnCreate := true

	transport := kubeRoundTrip(func(r *http.Request) (*http.Response, error) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.URL.Path == "/api/v1/namespaces/kube-system":
			return kubeResponse(200, `{"metadata":{"uid":"cluster-bj"}}`)
		case r.URL.Path == "/apis/autoscaling/v2/namespaces/prod/horizontalpodautoscalers":
			return kubeResponse(200, `{"items":`+hpaItems+`}`)
		case r.URL.Path == "/apis/apps/v1/namespaces/prod/deployments/search":
			if r.Method == http.MethodPatch {
				directPatchCount++
			}
			dep := map[string]any{
				"metadata": map[string]any{
					"name":            "search",
					"namespace":       "prod",
					"uid":             depUID,
					"generation":      depGen,
					"resourceVersion": "rv7",
					"annotations":     depAnnotations,
					"managedFields":   depManagers,
				},
				"spec": map[string]any{"replicas": depReplicas},
				"status": map[string]any{
					"observedGeneration": depGen,
					"replicas":           depReplicas,
					"updatedReplicas":    depReplicas,
					"availableReplicas":  depReplicas,
				},
			}
			raw, _ := json.Marshal(dep)
			return kubeResponse(200, string(raw))
		case r.URL.Path == "/apis/kubesentinel.io/v1alpha1/namespaces/prod/actionrequests" && r.Method == http.MethodPost:
			postCount++
			body, _ := io.ReadAll(r.Body)
			var ar sentinelActionRequest
			if err := json.Unmarshal(body, &ar); err != nil {
				return kubeResponse(400, err.Error())
			}
			if storedReq != nil && storedReq.Metadata.Name == ar.Metadata.Name {
				return kubeResponse(409, `{"reason":"AlreadyExists"}`)
			}
			ar.Metadata.UID = "ar-uid-99"
			if autoApplyOnCreate {
				depReplicas = ar.Spec.Scale.ToReplicas
				depGen++
				winOK := true
				ar.Status = sentinelRequestState{
					Phase:             "Verified",
					AppliedGeneration: depGen,
					AppliedReplicas:   ar.Spec.Scale.ToReplicas,
					TargetUID:         depUID,
					Verification:      &sentinelVerifyReceipt{Converged: true, WindowOK: &winOK, Evidence: "prom://p95_ok"},
				}
			} else {
				ar.Status = sentinelRequestState{Phase: "Pending", Reason: "AwaitingOperatorApproval"}
			}
			cp := ar
			storedReq = &cp
			raw, _ := json.Marshal(ar)
			return kubeResponse(201, string(raw))
		case strings.HasPrefix(r.URL.Path, "/apis/kubesentinel.io/v1alpha1/namespaces/prod/actionrequests/") && r.Method == http.MethodGet:
			name := strings.TrimPrefix(r.URL.Path, "/apis/kubesentinel.io/v1alpha1/namespaces/prod/actionrequests/")
			if storedReq == nil || storedReq.Metadata.Name != name {
				return kubeResponse(404, `{"reason":"NotFound"}`)
			}
			raw, _ := json.Marshal(storedReq)
			return kubeResponse(200, string(raw))
		}
		return kubeResponse(404, `{}`)
	})

	dry := false
	set, err := Build(Config{
		Tenant: "prod-team",
		Kubernetes: &KubernetesConfig{
			HTTPConfig: capability.HTTPConfig{URL: "http://kube.test", HTTP: &http.Client{Transport: transport}},
			Namespaces: []string{"prod"},
			DryRun:     &dry,
		},
		KubeSentinel: &KubeSentinelConfig{
			Targets:      []string{"deployment://prod/search"},
			MaxStep:      3,
			WaitTimeout:  capability.Duration(40 * time.Millisecond),
			PollInterval: capability.Duration(10 * time.Millisecond),
		},
	}, capability.Options{})
	if err != nil {
		t.Fatal(err)
	}

	findAction := func(s *capability.Set, name string) action.Executor {
		for _, ex := range s.Actions() {
			if ex.Descriptor().Name == name {
				return ex
			}
		}
		return nil
	}
	delegated := findAction(set, "kubesentinel.deployment.scale_out")
	direct := findAction(set, "deployment.scale")
	if delegated == nil || direct == nil {
		t.Fatalf("expected both executors registered, got %d", len(set.Actions()))
	}
	if delegated.Descriptor().SupportsRollback || delegated.Descriptor().Compensation != "" {
		t.Fatalf("v1 delegated executor must explicitly disable rollback/compensation: %+v", delegated.Descriptor())
	}

	basePlan := action.Plan{
		ID:            "act-1",
		TenantID:      "prod-team",
		WorkID:        "work-1",
		Generation:    1,
		ActionName:    "kubesentinel.deployment.scale_out",
		TargetRef:     "deployment://prod/search",
		TargetUID:     "dep-uid-1",
		TargetVersion: "7",
		PolicyVersion: "pol-v1",
		EffectKey:     "action:prod-team:sentinel001",
		Args:          json.RawMessage(`{"replicas":5}`),
	}

	// 1. Direct deployment.scale on a delegated target MUST be blocked (single-writer guarantee).
	directPlan := basePlan
	directPlan.ActionName = "deployment.scale"
	if pf, _ := direct.Preflight(context.Background(), directPlan); pf.Allowed {
		t.Fatal("direct deployment.scale must be blocked on KubeSentinel-delegated target")
	}
	if _, err := direct.Execute(context.Background(), directPlan, directPlan.EffectKey); !errors.Is(err, action.ErrNotApplied) || directPatchCount != 0 {
		t.Fatalf("direct execute must fail before write: err=%v patches=%d", err, directPatchCount)
	}

	// 2. Scale-in (3 -> 2) is rejected in v1.
	scaleIn := basePlan
	scaleIn.Args = json.RawMessage(`{"replicas":2}`)
	if pf, _ := delegated.Preflight(context.Background(), scaleIn); pf.Allowed {
		t.Fatal("scale-in must be rejected in v1")
	}

	// 3. HPA or GitOps field ownership blocks preflight.
	mu.Lock()
	hpaItems = `[{"spec":{"scaleTargetRef":{"kind":"Deployment","name":"search"}}}]`
	mu.Unlock()
	if pf, _ := delegated.Preflight(context.Background(), basePlan); pf.Allowed || !strings.Contains(strings.Join(pf.Reasons, " "), "HPA") {
		t.Fatalf("HPA ownership must block preflight: %+v", pf)
	}
	mu.Lock()
	hpaItems = `[]`
	depAnnotations["argocd.argoproj.io/tracking-id"] = "search:apps/Deployment:prod/search"
	mu.Unlock()
	if pf, _ := delegated.Preflight(context.Background(), basePlan); pf.Allowed || !strings.Contains(strings.Join(pf.Reasons, " "), "GitOps") {
		t.Fatalf("GitOps ownership must block preflight: %+v", pf)
	}
	mu.Lock()
	delete(depAnnotations, "argocd.argoproj.io/tracking-id")
	mu.Unlock()

	// 4. Preflight passes on clean KubeSentinel-owned target.
	pf, err := delegated.Preflight(context.Background(), basePlan)
	if err != nil || !pf.Allowed || pf.TargetVersion != "7" {
		t.Fatalf("clean preflight failed: pf=%+v err=%v", pf, err)
	}

	// 5. Async semantics (§3.4): if KubeSentinel accepts ActionRequest (Pending)
	// without applying within WaitTimeout, Execute MUST NOT claim completion and
	// MUST NOT fall back to direct Deployment patch.
	mu.Lock()
	autoApplyOnCreate = false
	mu.Unlock()
	_, execErr := delegated.Execute(context.Background(), basePlan, basePlan.EffectKey)
	if execErr == nil || errors.Is(execErr, action.ErrNotApplied) {
		t.Fatalf("accepted-but-unapplied ActionRequest must return uncertain error (EFFECT_UNKNOWN), got %v", execErr)
	}
	if directPatchCount != 0 || postCount != 1 {
		t.Fatalf("expected 1 ActionRequest POST and 0 direct patches, got post=%d patch=%d", postCount, directPatchCount)
	}

	// Inspect while still Pending returns Applied == nil (unknown/in-flight).
	ir, err := delegated.Inspect(context.Background(), basePlan)
	if err != nil || ir.Applied != nil {
		t.Fatalf("pending ActionRequest inspect must keep Applied=nil: ir=%+v err=%v", ir, err)
	}

	// Even if someone externally sets replicas=5 without KubeSentinel receipt,
	// identical replica count alone MUST NOT prove this action applied (§3.4).
	mu.Lock()
	depReplicas = 5
	storedReq.Status = sentinelRequestState{Phase: "Applied", AppliedReplicas: 0} // missing valid receipt
	mu.Unlock()
	ir, err = delegated.Inspect(context.Background(), basePlan)
	if err != nil || ir.Applied != nil {
		t.Fatalf("matching replica count without receipt must not claim Applied=true: ir=%+v err=%v", ir, err)
	}

	// Once KubeSentinel records the correlated receipt on the matching UID, Inspect confirms Applied & Ready.
	mu.Lock()
	depGen = 8
	winOK := true
	storedReq.Status = sentinelRequestState{
		Phase:             "Verified",
		AppliedGeneration: 8,
		AppliedReplicas:   5,
		TargetUID:         depUID,
		Verification:      &sentinelVerifyReceipt{Converged: true, WindowOK: &winOK, Evidence: "prom://p95_ok"},
	}
	mu.Unlock()
	ir, err = delegated.Inspect(context.Background(), basePlan)
	if err != nil || ir.Applied == nil || !*ir.Applied || ir.Ready == nil || !*ir.Ready {
		t.Fatalf("verified ActionRequest must inspect as Applied & Ready: ir=%+v err=%v", ir, err)
	}

	// 6. Conflicting digest under the same EffectKey immediately stops with ErrNotApplied.
	tampered := basePlan
	tampered.Args = json.RawMessage(`{"replicas":6}`)
	if _, err := delegated.Execute(context.Background(), tampered, basePlan.EffectKey); !errors.Is(err, action.ErrNotApplied) {
		t.Fatalf("digest mismatch under same resource name must refuse with ErrNotApplied, got %v", err)
	}

	// 7. Standalone Harness (without KubeSentinel section) builds and allows direct deployment.scale.
	standalone, err := Build(Config{
		Tenant: "prod-team",
		Kubernetes: &KubernetesConfig{
			HTTPConfig: capability.HTTPConfig{URL: "http://kube.test", HTTP: &http.Client{Transport: transport}},
			Namespaces: []string{"prod"},
			DryRun:     &dry,
		},
	}, capability.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if findAction(standalone, "kubesentinel.deployment.scale_out") != nil {
		t.Fatal("standalone config must not register kubesentinel actions")
	}

	// 8. Durable external approval wait & cancellation (§3.4): when DurableApprovalTimeout > 0,
	//    Execute releases immediately with ErrExternalApprovalPending and CancelExternal withdraws
	//    the unapplied ActionRequest cleanly.
	mu.Lock()
	storedReq = nil
	depGen = 7
	depReplicas = 3
	autoApplyOnCreate = false
	deleteCount := 0
	mu.Unlock()

	durableTransport := kubeRoundTrip(func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/apis/kubesentinel.io/v1alpha1/namespaces/prod/actionrequests/") {
			mu.Lock()
			deleteCount++
			storedReq = nil
			mu.Unlock()
			return kubeResponse(http.StatusOK, `{"status":"Success"}`)
		}
		return transport.RoundTrip(r)
	})
	durableSet, err := Build(Config{
		Tenant: "prod-team",
		Kubernetes: &KubernetesConfig{
			HTTPConfig: capability.HTTPConfig{URL: "http://kube.test", HTTP: &http.Client{Transport: durableTransport}},
			Namespaces: []string{"prod"},
			DryRun:     &dry,
		},
		KubeSentinel: &KubeSentinelConfig{
			Cluster:                "cluster-bj",
			Targets:                []string{"deployment://prod/search"},
			MaxStep:                4,
			WaitTimeout:            capability.Duration(50 * time.Millisecond),
			PollInterval:           capability.Duration(10 * time.Millisecond),
			DurableApprovalTimeout: capability.Duration(30 * time.Minute),
		},
	}, capability.Options{})
	if err != nil {
		t.Fatal(err)
	}
	durableExec := findAction(durableSet, "kubesentinel.deployment.scale_out")
	_, pendingErr := durableExec.Execute(context.Background(), basePlan, basePlan.EffectKey)
	if !errors.Is(pendingErr, action.ErrExternalApprovalPending) {
		t.Fatalf("expected ErrExternalApprovalPending on durable wait mode, got %v", pendingErr)
	}
	pendingInspect, err := durableExec.Inspect(context.Background(), basePlan)
	if err != nil || !pendingInspect.ExternalPending || pendingInspect.Applied != nil {
		t.Fatalf("expected ExternalPending=true and Applied=nil while pending, got %+v %v", pendingInspect, err)
	}
	canceller, ok := durableExec.(action.ExternalCanceller)
	if !ok {
		t.Fatal("expected KubeSentinel executor to implement ExternalCanceller")
	}
	cancelRes, err := canceller.CancelExternal(context.Background(), basePlan, action.ExternalApprovalWait{
		Provider:   "kubesentinel",
		RequestRef: "prod/" + sentinelRequestName(basePlan.EffectKey),
	}, "work cancelled")
	if err != nil || cancelRes.Applied == nil || *cancelRes.Applied || deleteCount != 1 {
		t.Fatalf("expected CancelExternal to DELETE unapplied ActionRequest and confirm Applied=false: res=%+v deleteCount=%d err=%v",
			cancelRes, deleteCount, err)
	}
}
