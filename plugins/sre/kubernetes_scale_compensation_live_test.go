//go:build integration

package sre

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"strconv"
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/cpkit"
)

func TestKubernetesScaleCompensationAgainstAPIServer(t *testing.T) {
	namespace, cfg := kubeLiveConfig(t)
	base, err := capability.NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	observeController := os.Getenv("HARNESS_KUBE_TEST_CONVERGENCE") == "1"
	image := os.Getenv("HARNESS_KUBE_TEST_IMAGE")
	if image == "" {
		image = kubeAcceptanceImage
	}
	for _, scenario := range []string{"restore", "controller-convergence", "lost-reply", "legacy-inspection", "replicas-changed", "recreated", "concurrent-write"} {
		t.Run(scenario, func(t *testing.T) {
			scheduled := scenario == "controller-convergence"
			lostReply := scenario == "lost-reply" || scenario == "legacy-inspection"
			if scheduled && !observeController {
				t.Skip("compensation convergence requires Pod scheduling")
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			name := "harness-p0-" + cpkit.NewID()
			path := deploymentPath(namespace, name)
			create := func() k8sDeployment {
				t.Helper()
				body := kubeAcceptanceDeployment(name, image, scheduled)
				body["spec"].(map[string]any)["replicas"] = 3
				var deployment k8sDeployment
				if err := base.Do(ctx, capability.Request{Method: http.MethodPost,
					Path: "/apis/apps/v1/namespaces/" + namespace + "/deployments", Body: body}, &deployment); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					cctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					defer cancel()
					if err := removeScaleFixture(cctx, base, path, deployment.Metadata.UID); err != nil &&
						!capability.IsStatus(err, http.StatusNotFound) && !capability.IsStatus(err, http.StatusConflict) {
						t.Error(err)
					}
				})
				return deployment
			}
			deployment := create()
			moveReplicas := func(ctx context.Context) error {
				return base.Do(ctx, capability.Request{Method: http.MethodPatch, Path: path, ContentType: "application/merge-patch+json",
					Body: []byte(`{"spec":{"replicas":4}}`)}, nil)
			}
			transport := cfg.HTTP.Transport
			writes := 0
			testConfig := cfg
			testConfig.HTTP = &http.Client{Timeout: 15 * time.Second, Transport: kubeRoundTrip(func(r *http.Request) (*http.Response, error) {
				if r.Method != http.MethodPatch || r.URL.Path != path {
					return transport.RoundTrip(r)
				}
				writes++
				if scenario == "concurrent-write" && writes == 2 {
					if err := moveReplicas(r.Context()); err != nil {
						return nil, err
					}
				}
				resp, err := transport.RoundTrip(r)
				if lostReply && writes == 1 && err == nil && resp.StatusCode == http.StatusOK {
					_ = resp.Body.Close()
					return nil, io.ErrUnexpectedEOF
				}
				return resp, err
			})}
			dryRun := false
			kube, err := newKubernetes(KubernetesConfig{HTTPConfig: testConfig, Namespaces: []string{namespace}, DryRun: &dryRun})
			if err != nil {
				t.Fatal(err)
			}
			deployment = waitForDeploymentObserved(t, ctx, kube.k, namespace, name, observeController, scheduled)
			ex := &k8sScale{kube}
			forward := action.Plan{ID: cpkit.NewID(), TargetRef: "deployment://" + namespace + "/" + name,
				TargetUID: deployment.Metadata.UID, TargetVersion: strconv.FormatInt(deployment.Metadata.Generation, 10),
				Args: json.RawMessage(`{"replicas":5}`), EffectKey: cpkit.NewID()}
			if scheduled {
				assertReplicaConvergence(t, ctx, kube.k, namespace, name, forward.TargetUID, 3)
			}
			record := action.Record{Plan: forward, DispatchClass: action.ConfirmedApplied}
			record.Result, err = ex.Execute(ctx, forward, forward.EffectKey)
			if lostReply {
				if !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Fatalf("expected lost response, got %v", err)
				}
				inspection, err := ex.Inspect(ctx, forward)
				if err != nil || inspection.Applied == nil || !*inspection.Applied {
					t.Fatalf("inspect: %+v %v", inspection, err)
				}
				if scenario == "legacy-inspection" {
					inspection.Detail = nil
				}
				record.Inspect = &inspection
			} else if err != nil {
				t.Fatal(err)
			}
			if scheduled {
				waitForVerifiedDeployment(t, ctx, ex, forward)
				assertReplicaConvergence(t, ctx, kube.k, namespace, name, forward.TargetUID, 5)
			} else if deployment.Status.ObservedGeneration != 0 {
				waitForDeploymentObserved(t, ctx, kube.k, namespace, name, true, false)
			}
			if scenario == "legacy-inspection" {
				unpinned := record
				unpinned.TargetVersion = ""
				if _, err := ex.PlanCompensation(ctx, unpinned); !errors.Is(err, action.ErrPrecondition) {
					t.Fatalf("compensation accepted a legacy inspection without a pinned Deployment generation: %v", err)
				}
			}
			restore, err := ex.PlanCompensation(ctx, record)
			if err != nil || string(restore.Args) != `{"replicas":3}` {
				t.Fatalf("compensation: %+v %v", restore, err)
			}
			compensation := action.Plan{TargetRef: forward.TargetRef, TargetUID: restore.TargetUID, TargetVersion: restore.TargetVersion,
				Args: restore.Args, EffectKey: cpkit.NewID(), CompensatesID: forward.ID, RestoreEffectKey: forward.EffectKey}
			want, expectedWrites := int32(3), 2
			switch scenario {
			case "replicas-changed":
				if err := moveReplicas(ctx); err != nil {
					t.Fatal(err)
				}
				want, expectedWrites = 4, 1
			case "recreated":
				if err := removeScaleFixture(ctx, base, path, deployment.Metadata.UID); err != nil {
					t.Fatal(err)
				}
				create()
				expectedWrites = 1
			case "concurrent-write":
				want = 4
			}
			_, err = ex.Execute(ctx, compensation, compensation.EffectKey)
			restored := scenario == "restore" || scheduled || lostReply
			if restored {
				if err != nil {
					t.Fatal(err)
				}
			} else if !errors.Is(err, action.ErrNotApplied) {
				t.Fatalf("expected stale compensation refusal, got %v", err)
			}
			final, err := kube.k.deployment(ctx, namespace, name)
			if err != nil || final.replicas() != want || writes != expectedWrites ||
				annotated(final.Metadata, compensation.EffectKey) != restored {
				t.Fatalf("deployment replicas=%d, writes=%d, err=%v", final.replicas(), writes, err)
			}
			if scheduled {
				waitForVerifiedDeployment(t, ctx, ex, compensation)
				assertReplicaConvergence(t, ctx, kube.k, namespace, name, forward.TargetUID, 3)
			}
		})
	}
}

func assertReplicaConvergence(t *testing.T, ctx context.Context, kube *kube, namespace, name, uid string, want int32) {
	t.Helper()
	d, err := kube.deployment(ctx, namespace, name)
	if err != nil {
		t.Fatal(err)
	}
	if d.Metadata.UID != uid || d.Status.ObservedGeneration < d.Metadata.Generation ||
		d.replicas() != want || d.Status.ReadyReplicas != want || d.Status.AvailableReplicas != want || d.Status.Replicas != want {
		t.Fatalf("deployment did not converge to %d replicas: generation=%d status=%+v", want, d.Metadata.Generation, d.Status)
	}
	t.Logf("controller observed generation %d with %d ready and %d available replicas",
		d.Status.ObservedGeneration, d.Status.ReadyReplicas, d.Status.AvailableReplicas)
}

func removeScaleFixture(ctx context.Context, client *capability.Client, path, uid string) error {
	return client.Do(ctx, capability.Request{Method: http.MethodDelete, Path: path, Body: map[string]any{
		"apiVersion": "v1", "kind": "DeleteOptions", "propagationPolicy": "Background",
		"preconditions": map[string]string{"uid": uid},
	}}, nil)
}
