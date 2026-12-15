package impact

import (
	"context"
	"encoding/json"
	"slices"
	"testing"
	"time"

	"go-sre-harness/internal/tools"
)

type memChangeStore struct {
	changes []Change
}

func (m *memChangeStore) RecordChange(_ context.Context, c Change) (Change, bool, error) {
	m.changes = append(m.changes, c)
	return c, true, nil
}

func (m *memChangeStore) ChangesFor(_ context.Context, tenantID string, subjects []string, from, to time.Time, limit int) ([]Change, error) {
	set := map[string]bool{}
	for _, s := range subjects {
		set[s] = true
	}
	var out []Change
	for _, c := range m.changes {
		if c.TenantID != tenantID || c.StartedAt.Before(from) || c.StartedAt.After(to) {
			continue
		}
		matched := false
		for _, sub := range c.AffectedSubjects {
			if set[sub] {
				matched = true
				break
			}
		}
		if matched {
			out = append(out, c)
			if limit > 0 && len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}

type staticTopo map[string]int

func (t staticTopo) Neighbors(_ context.Context, _, _ string, _ int) (map[string]int, error) {
	return t, nil
}

func TestControlGroupAndHistoricalCutoff(t *testing.T) {
	onset := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	store := &memChangeStore{
		changes: []Change{
			{
				ID:               "argocd:rev-101",
				TenantID:         "t1",
				Category:         CategoryRelease,
				Source:           "argocd",
				StartedAt:        onset.Add(-12 * time.Minute),
				BeforeRef:        "search:v1.8",
				AfterRef:         "search:v1.9",
				AffectedSubjects: []string{"deployment://prod/search-beijing"},
				Summary:          "rollout search v1.9 in beijing",
				RecordedAt:       onset.Add(-11 * time.Minute),
			},
			{
				ID:               "configcenter:cfg-55",
				TenantID:         "t1",
				Category:         CategoryConfig,
				Source:           "configcenter",
				StartedAt:        onset.Add(-6 * time.Minute),
				BeforeRef:        "rerank-timeout=150ms",
				AfterRef:         "rerank-timeout=450ms",
				AffectedSubjects: []string{"deployment://prod/ranker-beijing"},
				Summary:          "update rerank timeout",
				RecordedAt:       onset.Add(-5 * time.Minute),
			},
			{
				// Future rollout in shanghai after asOf: must not leak into historical replay.
				ID:               "argocd:rev-109",
				TenantID:         "t1",
				Category:         CategoryRelease,
				Source:           "argocd",
				StartedAt:        onset.Add(15 * time.Minute),
				BeforeRef:        "search:v1.8",
				AfterRef:         "search:v1.9",
				AffectedSubjects: []string{"deployment://prod/search-shanghai"},
				Summary:          "later shanghai rollout",
				RecordedAt:       onset.Add(16 * time.Minute),
			},
			{
				// Backdated change recorded AFTER asOf: must also not leak at asOf.
				ID:               "manual:late-audit",
				TenantID:         "t1",
				Category:         CategoryManual,
				Source:           "console",
				StartedAt:        onset.Add(-4 * time.Minute),
				AffectedSubjects: []string{"deployment://prod/search-guangzhou"},
				Summary:          "late backfilled audit record",
				RecordedAt:       onset.Add(30 * time.Minute),
			},
		},
	}

	topo := staticTopo{
		"deployment://prod/search-beijing": 0,
		"deployment://prod/ranker-beijing": 1,
	}
	peers := []string{
		"deployment://prod/search-shanghai",
		"deployment://prod/search-guangzhou",
	}
	asOf := onset.Add(2 * time.Minute)

	rep, err := AnalyzeWithControlGroup(context.Background(), store, topo, "t1", Symptom{
		Subject:   "deployment://prod/search-beijing",
		StartedAt: onset,
		Window:    time.Hour,
	}, peers, asOf)
	if err != nil {
		t.Fatal(err)
	}
	if !rep.SimultaneousChanges {
		t.Fatalf("expected simultaneous_changes=true when release + config both changed: %+v", rep)
	}
	if len(rep.ChangedSubjects) != 2 {
		t.Fatalf("expected 2 changed subjects, got %+v", rep.ChangedSubjects)
	}
	wantUnchanged := []string{"deployment://prod/search-guangzhou", "deployment://prod/search-shanghai"}
	if !slices.Equal(rep.UnchangedControlGroup, wantUnchanged) {
		t.Fatalf("expected unchanged control group %v, got %v", wantUnchanged, rep.UnchangedControlGroup)
	}
	if len(rep.CounterexampleChecks) < 2 {
		t.Fatalf("expected counterexample checks to be generated, got %+v", rep.CounterexampleChecks)
	}

	tool := Tool(store, topo, func() time.Time { return asOf })
	ctx := tools.WithCallInfo(context.Background(), tools.CallInfo{TenantID: "t1", RunID: "r1"})
	args, _ := json.Marshal(map[string]any{
		"subject":       "deployment://prod/search-beijing",
		"started_at":    onset.Format(time.RFC3339),
		"window":        "1h",
		"peer_subjects": peers,
		"as_of":         asOf.Format(time.RFC3339),
	})
	raw, err := tool.Invoke(ctx, "r1", args)
	if err != nil {
		t.Fatal(err)
	}
	var decoded struct {
		Leads                 []Lead   `json:"leads"`
		UnchangedControlGroup []string `json:"unchanged_control_group"`
		SimultaneousChanges   bool     `json:"simultaneous_changes"`
	}
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	if !decoded.SimultaneousChanges || len(decoded.Leads) != 2 || !slices.Equal(decoded.UnchangedControlGroup, wantUnchanged) {
		t.Fatalf("unexpected tool output: %+v", decoded)
	}
}
