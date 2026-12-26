package sre

import (
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"
)

func TestReleaseAgentsCanReadKubernetes(t *testing.T) {
	agents := ServiceReleaseIncidentTemplate().Stages[0].Agents
	for _, a := range agents {
		if !strings.Contains(a.RunSpec.Goal, "all outcomes") || !strings.Contains(a.RunSpec.Goal, "numerator") {
			t.Errorf("%s lacks error ratio verification guidance", a.Role)
		}
		for _, name := range []string{"k8s.describe", "k8s.events"} {
			if !slices.Contains(a.AllowedTools, name) {
				t.Errorf("%s missing %s", a.Role, name)
			}
		}
	}
}

func TestDescribeDeploymentWithHistory(t *testing.T) {
	reads := 0
	k := actionKube(t, true, func(r *http.Request) (*http.Response, error) {
		if r.Method != "GET" {
			t.Fatal(r.Method)
		}
		reads++
		switch r.URL.Path {
		case "/apis/apps/v1/namespaces/prod/deployments/cart":
			return kubeResponse(200, strings.Replace(deploymentSnapshot, `"uid":"uid-1"`, `"uid":"uid-1","name":"cart","namespace":"prod","annotations":{"deployment.kubernetes.io/revision":"4"}`, 1))
		case "/apis/apps/v1/namespaces/prod/replicasets":
			return kubeResponse(200, `{"items":[
    {"metadata":{"annotations":{"deployment.kubernetes.io/revision":"3"},"ownerReferences":[{"uid":"unrelated","controller":true,"kind":"Deployment"}]},"spec":{"template":{"spec":{"containers":[{"name":"app","image":"foreign:v1"}]}}}},
    {"metadata":{"annotations":{"deployment.kubernetes.io/revision":"2"},"ownerReferences":[{"uid":"uid-1","controller":true,"kind":"Deployment"}]},"spec":{"template":{"spec":{"containers":[{"name":"app","image":"checkout:v1"}]}}}}
   ]}`)
		default:
			t.Fatal(r.URL)
		}
		return nil, nil
	})
	read := func(extra string) map[string]any {
		t.Helper()
		b, err := k.describe(t.Context(), "", json.RawMessage(`{"kind":"deployment","namespace":"prod","name":"cart"`+extra+`}`))
		if err != nil {
			t.Fatal(err)
		}
		var v map[string]any
		if err = json.Unmarshal(b, &v); err != nil {
			t.Fatal(err)
		}
		return v
	}
	if v := read(""); v["previous_image"] != nil || reads != 1 {
		t.Fatalf("unexpected extra history: %v", v)
	}
	if v := read(`,"include_history":true`); v["previous_image"] != "checkout:v1" || v["image"] != "checkout:v2" || v["container"] != "app" || reads != 3 {
		t.Fatalf("missing owned rollback candidate: %v", v)
	}
}
