package sre

import (
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"testing"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/tools"
)

func TestConfigTransition(t *testing.T) {
	const target = "configmap://ops/routing"
	var mu sync.Mutex
	current := "primary"
	uid, rv, marker := "u", "15", ""
	writes := 0
	srv := serve(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.URL.Path != "/api/v1/namespaces/ops/configmaps/routing" {
			t.Error(r.URL.Path)
			http.NotFound(w, r)
			return
		}
		if r.Method == "PATCH" {
			var patch struct {
				Metadata objMeta
				Data     map[string]string
			}
			if json.NewDecoder(r.Body).Decode(&patch) != nil || patch.Metadata.ResourceVersion != "15" || patch.Metadata.UID != "u" || len(patch.Data) != 1 || patch.Data["path"] != "reserve" || patch.Metadata.Annotations[effectKeyAnno] != "receipt" {
				t.Error("invalid CAS patch")
			}
			if r.URL.Query().Get("dryRun") != "All" {
				writes++
				current = "reserve"
				rv = "16"
				marker = "receipt"
			}
		}
		json.NewEncoder(w).Encode(map[string]any{"metadata": map[string]any{"name": "routing", "namespace": "ops", "uid": uid, "resourceVersion": rv, "annotations": map[string]string{effectKeyAnno: marker}}, "data": map[string]string{"path": current, "hidden": "sensitive"}})
	})
	cfg := KubernetesConfig{HTTPConfig: capability.HTTPConfig{URL: srv.URL}, Namespaces: []string{"ops"}}
	build := func() (*capability.Set, error) {
		return Build(Config{Tenant: "t", Kubernetes: &cfg}, capability.Options{})
	}
	set, err := build()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := tools.NewRegistry(set.Tools()...).Lookup("k8s.config_options"); ok {
		t.Fatal("unexpected tool")
	}
	rule := ConfigTransition{Target: target, Key: "path", From: "primary", To: "reserve"}
	cfg.ConfigTransitions = []ConfigTransition{rule, rule}
	if _, err := build(); err == nil {
		t.Fatal("duplicate rule")
	}
	cfg.ConfigTransitions = []ConfigTransition{rule}
	live := false
	cfg.DryRun = &live
	set, err = build()
	if err != nil {
		t.Fatal(err)
	}
	tool, ok := tools.NewRegistry(set.Tools()...).Lookup("k8s.config_options")
	if !ok {
		t.Fatal("missing tool")
	}
	data, err := tool.Invoke(t.Context(), "", json.RawMessage(`{"target":"configmap://ops/routing"}`))
	if err != nil || strings.Contains(string(data), "sensitive") || !strings.Contains(string(data), "reserve") {
		t.Fatal(string(data), err)
	}
	var ex action.Executor
	for _, e := range set.Actions() {
		if e.Descriptor().Name == "config.transition" {
			ex = e
		}
	}
	if ex == nil {
		t.Fatal("missing action")
	}
	p := action.Plan{TargetRef: target, TargetUID: "u", TargetVersion: "15", EffectKey: "receipt", Args: json.RawMessage(`{"key":"path","from":"primary","to":"reserve"}`)}
	pf, err := ex.Preflight(t.Context(), p)
	if err != nil || !pf.Allowed || pf.Preview.Diffs[0].Before != "primary" {
		t.Fatal(pf, err)
	}
	p.ResolvedEffectHash = pf.ResolvedEffectHash
	for _, bad := range []string{`{"key":"other","KEY":"path","from":"primary","to":"reserve"}`, `{"key":"hidden","from":"sensitive","to":"reserve"}`, `{"key":"path","from":"primary","to":"OTHER"}`, `{"key":"path","from":"primary","to":"reserve","x":1}`} {
		b := p
		b.Args = json.RawMessage(bad)
		if _, err := ex.Execute(t.Context(), b, p.EffectKey); err == nil {
			t.Fatal("out of scope")
		}
	}
	for i := range 4 {
		b := p
		switch i {
		case 0:
			b.TargetUID = "new"
		case 1:
			b.TargetVersion = "16"
		case 2:
			b.TargetRef = "configmap://other/routing"
		case 3:
			b.ResolvedEffectHash = "other"
		}
		if _, err := ex.Execute(t.Context(), b, p.EffectKey); err == nil {
			t.Fatal("stale", i)
		}
	}
	if _, err := ex.Execute(t.Context(), p, p.EffectKey); err != nil {
		t.Fatal(err)
	}
	if _, err := ex.Execute(t.Context(), p, p.EffectKey); err == nil {
		t.Fatal("repeated write")
	}
	got, err := ex.Inspect(t.Context(), p)
	if err != nil || got.Applied == nil || !*got.Applied || got.Ready == nil || !*got.Ready {
		t.Fatal(got, err)
	}
	mu.Lock()
	uid = "new"
	if writes != 1 {
		t.Error(writes)
	}
	mu.Unlock()
	got, err = ex.Inspect(t.Context(), p)
	if err == nil && got.Applied != nil {
		t.Fatal("recreated")
	}
}

func TestConfigProposalNeverRewritesFieldPaths(t *testing.T) {
	const target = "configmap://ops/routing"
	s := configChanges{rules: []ConfigTransition{{target, "mode", "a", "b"}}}
	plan := action.Plan{TargetRef: target, TargetUID: "uid", TargetVersion: "2", Args: json.RawMessage(`{"key":"data.mode","from":"a","to":"b"}`)}
	pf, err := s.Preflight(t.Context(), plan)
	if err != nil || pf.Allowed || !pf.InvalidArguments {
		t.Fatalf("expected a new proposal, got %+v %v", pf, err)
	}
	if _, err := s.transition(plan); err == nil {
		t.Fatal("path bypassed authorization")
	}
	plan.Args = json.RawMessage(`{"key":"data.mode","from":"a","to":"x"}`)
	pf, err = s.Preflight(t.Context(), plan)
	if err != nil || pf.Allowed || pf.InvalidArguments {
		t.Fatalf("out-of-policy change marked repairable: %+v %v", pf, err)
	}
	s.rules = append(s.rules, ConfigTransition{target, "data.mode", "a", "x"})
	got, err := s.transition(plan)
	if err != nil || got.Key != "data.mode" {
		t.Fatalf("altered literal key: %+v %v", got, err)
	}
}
