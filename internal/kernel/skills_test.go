package kernel_test

import (
	"encoding/json"
	"errors"
	"testing"

	"go-sre-harness/internal/cognitive"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/extensions"
	"go-sre-harness/internal/kernel"
)

func TestSkillVersionPinnedAndRevokedBeforeNextReason(t *testing.T) {
	rt := &extensions.Runtime{}
	agent := &scripted{decide: func(n int, in cognitive.ReasoningInput) (domain.Decision, error) {
		if n < 2 {
			if len(in.Skills) != 1 || in.Skills[0].Instructions != "v1" {
				t.Errorf("step %d skills %+v", n, in.Skills)
			}
			if n == 0 {
				return toolDecision("metrics.read", `{"q":1}`), nil
			}
			return toolDecision("metrics.read", `{"q":2}`), nil
		}
		if len(in.Skills) > 0 {
			t.Errorf("revoked skill leaked from immutable snapshot %+v", in.Skills)
		}
		return finalDecision("done"), nil
	}}
	env := newLoopEnv(t, kernel.Config{Skills: rt}, agent, "", nil, fixedTool{name: "metrics.read", out: `{}`})
	rt.Store = env.st
	if _, err := env.st.SnapshotKVVersions(t.Context(), "t1", "missing"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("missing snapshot: %v", err)
	}
	put := func(tenant, body string, enabled bool) {
		raw, err := json.Marshal(map[string]string{"description": "checkout", "instructions": body})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := env.st.UpsertExtension(t.Context(), extensions.Record{TenantID: tenant, Kind: extensions.KindSkill, Name: "triage", Spec: raw, Enabled: enabled}, nil); err != nil {
			t.Fatal(err)
		}
	}
	put("t1", "v1", true)
	put("t2", "foreign", true)
	if err := rt.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	env.drive(t, 2)
	put("t1", "v2", true)
	if err := rt.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	env.drive(t, 2)
	put("t1", "v2", false)
	if r := env.drive(t, 1); r.Status != domain.RunCompleted {
		t.Fatal(r.Status)
	}
}

func TestSkillManifestRequiresValidDigestAndReferences(t *testing.T) {
	raw := json.RawMessage(`{"id":"triage","version":"1.2.0","description":"checkout","instructions":"v1","tool_refs":["metrics.read"],"model_compat":["default"],"risk":"R0","test_suite":"incident-v1","mode":"auto"}`)
	out, err := extensions.Validate(extensions.KindSkill, "triage", raw, extensions.Options{})
	if err != nil {
		t.Fatal(err)
	}
	var rec map[string]any
	if json.Unmarshal(out, &rec) != nil || rec["digest"] == nil {
		t.Fatal(string(out))
	}
	rec["instructions"] = "changed"
	changed, _ := json.Marshal(rec)
	if _, err := extensions.Validate(extensions.KindSkill, "triage", changed, extensions.Options{}); err == nil {
		t.Fatal("mismatched digest accepted")
	}
}
