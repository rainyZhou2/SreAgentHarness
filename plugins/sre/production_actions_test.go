package sre

import (
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/capability"
)

func TestCordonRejectsVersionDrift(t *testing.T) {
	n := 0
	k := actionKube(t, false, func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodPatch {
			n++
		}
		return kubeResponse(200, `{"metadata":{"uid":"same","resourceVersion":"rv8"}}`)
	})
	a := &nodeCordon{k}
	p := action.Plan{TargetRef: "node://gpu", TargetUID: "same", TargetVersion: "rv7"}
	if pf, _ := a.Preflight(ctx, p); pf.Allowed {
		t.Error("stale preflight")
	}
	if _, err := a.Execute(ctx, p, "k"); !errors.Is(err, action.ErrNotApplied) || n != 0 {
		t.Errorf("writes=%d err=%v", n, err)
	}
	p.TargetVersion = "rv8"
	if pf, _ := a.Preflight(ctx, p); !pf.Allowed || pf.TargetVersion != "rv8" {
		t.Errorf("current version not pinned: %+v", pf)
	}
}

func TestProviderVersionCollection(t *testing.T) {
	k := actionKube(t, false, func(r *http.Request) (*http.Response, error) {
		switch r.URL.Path {
		case "/api/v1/nodes":
			return kubeResponse(200, `{"items":[{"metadata":{"name":"gpu","uid":"node1","resourceVersion":"v19"}}]}`)
		case "/apis/networking.istio.io/v1beta1/namespaces/prod/virtualservices":
			return kubeResponse(200, `{"items":[{"metadata":{"name":"app","namespace":"prod","uid":"mesh1","generation":14,"resourceVersion":"rv15"}}]}`)
		}
		return kubeResponse(200, `{"items":[]}`)
	})
	set, err := capability.NewSet(capability.Options{Tenant: "acme"}, k, newTraffic(TrafficConfig{}, k.k))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ id, collector, ref, pred, value string }{{"kubernetes", "topology", "node://gpu", "resource_version", "v19"}, {"traffic", "routes", "virtualservice://prod/app", "generation", "14"}} {
		rec := &recorder{}
		if err := set.CollectOnce(ctx, rec.env(), tc.id, tc.collector); err != nil {
			t.Error(err)
			continue
		}
		if f, ok := rec.fact(tc.ref, tc.pred); !ok || f.Value != tc.value {
			t.Errorf("missing %s/%s: %+v", tc.ref, tc.pred, f)
		}
	}
}

func TestProviderWritesRequirePins(t *testing.T) {
	writes := 0
	k := actionKube(t, false, func(r *http.Request) (*http.Response, error) {
		if r.Method != http.MethodGet {
			writes++
		}
		return kubeResponse(200, `{"metadata":{"uid":"one","generation":1,"resourceVersion":"1"},"spec":{"http":[{"route":[{"destination":{"host":"a"},"weight":50},{"destination":{"host":"b"},"weight":50}]}]}}`)
	})
	for _, tc := range []struct {
		exec action.Executor
		ref  string
		args json.RawMessage
	}{
		{&nodeCordon{k}, "node://gpu", json.RawMessage(`{}`)},
		{&trafficShift{newTraffic(TrafficConfig{}, k.k)}, "virtualservice://prod/llama", json.RawMessage(`{"weights":{"a":60,"b":40}}`)},
	} {
		for _, p := range []action.Plan{{TargetVersion: "1"}, {TargetUID: "one"}} {
			p.TargetRef, p.Args = tc.ref, tc.args
			if _, err := tc.exec.Execute(ctx, p, "key"); !errors.Is(err, action.ErrNotApplied) || writes > 0 {
				t.Errorf("%s unpinned writes=%d err=%v", tc.ref, writes, err)
			}
		}
	}
}
