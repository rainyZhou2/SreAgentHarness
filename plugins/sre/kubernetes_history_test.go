package sre

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"go-sre-harness/internal/action"
)

func TestImplicitRollbackBindsReviewedHistory(t *testing.T) {
	previous := "checkout:v1"
	writes := 0
	live := ""
	k := actionKube(t, false, func(r *http.Request) (*http.Response, error) {
		if r.Method != http.MethodGet {
			writes++
			return kubeResponse(200, deploymentSnapshot)
		}
		if live != "" {
			return kubeResponse(200, fmt.Sprintf(`{"metadata":{"uid":"uid-1","generation":8,"annotations":{%q:"key"}},"spec":{"replicas":1,"template":{"spec":{"containers":[{"name":"app","image":%q}]}}},"status":{"observedGeneration":8,"replicas":1,"updatedReplicas":1,"availableReplicas":1}}`, effectKeyAnno, live))
		}
		if strings.HasSuffix(r.URL.Path, "/replicasets") {
			return kubeResponse(200, fmt.Sprintf(`{"items":[{"metadata":{"annotations":{"deployment.kubernetes.io/revision":"1"},"ownerReferences":[{"uid":"uid-1","controller":true,"kind":"Deployment"}]},"spec":{"template":{"spec":{"containers":[{"name":"app","image":%q}]}}}}]}`, previous))
		}
		return kubeResponse(200, strings.Replace(deploymentSnapshot, `"uid":"uid-1"`, `"uid":"uid-1","annotations":{"deployment.kubernetes.io/revision":"2"}`, 1))
	})
	executor := &k8sRollback{k}
	p := action.Plan{TargetRef: "deployment://prod/checkout", TargetVersion: "7", TargetUID: "uid-1", Args: json.RawMessage(`{}`)}
	pf, err := executor.Preflight(t.Context(), p)
	if err != nil || !pf.Allowed || pf.Preview == nil || len(pf.Preview.Diffs) != 1 || pf.Preview.Diffs[0].After != previous {
		t.Fatalf("preflight: %+v %v", pf, err)
	}
	if _, err := executor.Execute(t.Context(), p, "key"); !errors.Is(err, action.ErrNotApplied) || writes != 0 {
		t.Fatalf("unbound image: writes=%d err=%v", writes, err)
	}
	p.ResolvedEffectHash = pf.ResolvedEffectHash
	if p.ResolvedEffectHash == "" {
		t.Fatal("missing reviewed image binding")
	}
	previous = "checkout:stale"
	if _, err := executor.Execute(t.Context(), p, "key"); !errors.Is(err, action.ErrNotApplied) || writes != 0 {
		t.Fatalf("unreviewed image: writes=%d err=%v", writes, err)
	}

	previous = "checkout:v1"
	if _, err := executor.Execute(t.Context(), p, "key"); err != nil || writes != 1 {
		t.Fatalf("reviewed image: writes=%d err=%v", writes, err)
	}

	p.EffectKey = "key"
	for _, image := range []string{"checkout:stale", previous} {
		live = image
		result, err := executor.Inspect(t.Context(), p)
		if err != nil || result.Ready == nil || *result.Ready != (live == previous) {
			t.Fatalf("inspect %s: %+v %v", live, result, err)
		}
	}
}
