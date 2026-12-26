package app

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadWorkPolicyOverrides(t *testing.T) {
	path := filepath.Join(t.TempDir(), "service.yaml")
	load := func(base File, body string) File {
		t.Helper()
		if err := os.WriteFile(path, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
		f, err := LoadFile(path, base)
		if err != nil {
			t.Fatal(err)
		}
		return f
	}
	f := load(File{}, `work:
  incident_policies:
    - tenant_id: shop
      subject: service://prod/cart
      ack_seconds: 120
      handoff_seconds: 300
      update_seconds: 900
      escalate_to: shop-oncall
      levels: [{name: SEV3, min_affected_bps: 0}]
  scheduling: {max_boost: 8}
  observability: {}
  authority: {revision: [deploy]}
`)
	for _, file := range []File{f, load(f, "work: {}")} {
		policies, err := file.Work.DutyPolicies()
		if err != nil || policies[[2]string{"shop", "service://prod/cart"}].AckSeconds != 120 {
			t.Errorf("duty policy dropped: %v %v", policies, err)
		}
		w := file.Work
		if w.Scheduling == nil || w.Scheduling.MaxBoost != 8 || w.Observability == nil || len(w.Authority["revision"]) != 1 {
			t.Error("work configuration lost during merge")
		}
	}
	cleared := load(f, "work: {incident_policies: [], authority: {}}")
	if len(cleared.Work.IncidentPolicies) != 0 || len(cleared.Work.Authority) != 0 {
		t.Error("explicit empty settings retained defaults")
	}
}

func TestLoadConfiguredEventGoal(t *testing.T) {
	path := filepath.Join(t.TempDir(), "service.json")
	const raw = `{"work":{"event_goals":[{"key":{"tenant_id":"shop","template_id":"incident","subject":"service://prod/cart"},"success":{"all_of":[{"id":"ready","kind":"state","state":{"predicate":"healthy","equals":"yes"}}]}}]}}`
	if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
		t.Fatal(err)
	}
	f, err := LoadFile(path, File{})
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(f.Work)
	if err != nil || !strings.Contains(string(data), "service://prod/cart") {
		t.Fatalf("missing event goal %s %v", data, err)
	}
}
