package planner

import (
	"encoding/json"
	"strings"
	"testing"

	"go-sre-harness/internal/tools"
)

func TestPlannerOffersConstrainedChildContract(t *testing.T) {
	type node struct{ Properties map[string]json.RawMessage }
	type nodes struct{ Items node }
	type graph struct{ Properties map[string]nodes }
	var schema struct{ Properties map[string]graph }
	if err := json.Unmarshal(submitFlowSchema, &schema); err != nil {
		t.Fatal(err)
	}
	fields := schema.Properties["flow"].Properties["nodes"].Items.Properties
	for _, k := range []string{"branch_quorum", "budget", "input_refs", "reuse_max_age_ms"} {
		if fields[k] == nil || !strings.Contains(systemPrompt, k) {
			t.Errorf("planner missing %s", k)
		}
	}
}
func TestPlannerCacheBindsCatalogAndEvidence(t *testing.T) {
	in := Input{Tools: []tools.Descriptor{{Name: "probe", Version: "1"}}, Exemplars: []Exemplar{{MemoryID: "case", Content: "expired playbook"}}}
	key := func() string { return cacheKey("t", in, Config{}, 10, Budget{}) }
	before := key()
	in.Tools[0].Version = "2"
	if key() == before {
		t.Error("catalog version ignored")
	}
	in.Tools[0].Version = "1"
	in.Exemplars[0].Content = "replacement"
	if key() == before {
		t.Error("same memory id changed content")
	}
}

func TestPlannerMalformedSchemaIsUncacheable(t *testing.T) {
	in := Input{Tools: []tools.Descriptor{{Name: "broken", InputSchema: json.RawMessage(`{`)}}}
	if key := cacheKey("tenant", in, Config{}, 10, Budget{}); key != "" {
		t.Fatalf("malformed schema yielded shared key %q", key)
	}
}
