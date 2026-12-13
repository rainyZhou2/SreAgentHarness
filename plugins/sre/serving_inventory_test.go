package sre

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/quota"
)

func gpuFixture(path string) string {
	switch path {
	case "/api/v1/namespaces/kube-system":
		return `{"metadata":{"uid":"cluster-east"}}`
	case "/api/v1/nodes":
		return `{"items":[{"metadata":{"name":"gpu-node","uid":"gpu-uid"},"status":{"allocatable":{"pods":"32","nvidia.com/gpu":"8"},"conditions":[{"type":"Ready","status":"True"}]}}]}`
	case "/api/v1/pods", "/apis/autoscaling/v2/namespaces/prod/horizontalpodautoscalers":
		return `{"items":[]}`
	}
	return ""
}

func TestManagedOwnershipAndCooldown(t *testing.T) {
	hpa := `{"items":[{"spec":{"scaleTargetRef":{"kind":"Deployment","name":"pool"}}}]}`
	k := actionKube(t, false, func(r *http.Request) (*http.Response, error) { return kubeResponse(200, hpa) })
	a := servingScale{i: &inference{k: k.k}}
	sp := scalePlan{pool: &ServingPool{}, ns: "prod", name: "pool"}
	m := &sp.d.Metadata
	m.Annotations = map[string]string{replicaOwner: "sre-harness"}
	check := func(restore bool) error { return a.checkOwnership(context.Background(), sp, restore) }
	if err := check(false); err == nil || !strings.Contains(err.Error(), "HPA") {
		t.Fatal(err)
	}
	hpa = `{"items":[]}`
	delete(m.Annotations, replicaOwner)
	if check(false) == nil {
		t.Fatal("missing ownership allowed")
	}
	m.Annotations[replicaOwner] = "sre-harness"
	if err := check(false); err != nil {
		t.Fatal(err)
	}
	m.UID, m.Generation, m.Annotations[effectKeyAnno] = "u", 4, "k"
	r := scaleReceipt{UID: "u", Generation: 3, Before: 2, After: 1, EffectKey: "k", ResourceVersion: "a", IssuedAt: time.Now().Unix()}
	data, _ := json.Marshal(r)
	m.Annotations[scaleReceiptAnnotation] = string(data)
	if !errors.Is(check(false), quota.ErrExhausted) || check(true) != nil {
		t.Fatal("cooldown or restore failed")
	}
	m.Generation++
	if !errors.Is(check(true), action.ErrNotApplied) {
		t.Fatal("external drift permitted")
	}
}
