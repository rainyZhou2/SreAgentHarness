package workbench

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/experience"
	"go-sre-harness/internal/store/cpsql"
)

func TestRepeatedActionInspectionIsBoundToEffect(t *testing.T) {
	e := simExecutor{spec: SimAction{Attempts: []Attempt{{Outcome: "not_applied"}, {Outcome: "unknown", Inspect: "unknown"}}}}
	ctx := context.Background()
	for _, key := range []string{"1", "2"} {
		if _, err := e.Execute(ctx, action.Plan{EffectKey: key}, key); err == nil {
			t.Fatal("unexpected success")
		}
	}
	a, _ := e.Inspect(ctx, action.Plan{EffectKey: "1"})
	b, _ := e.Inspect(ctx, action.Plan{EffectKey: "2"})
	if a.Applied == nil || *a.Applied || b.Applied != nil {
		t.Fatal("attempt identity lost")
	}
}

func TestTimelinePlaybackBoundaries(t *testing.T) {
	dir := t.TempDir()
	c := load(t, "01-rollback-verified.json")
	run, err := (&Runner{Dir: dir}).Run(t.Context(), c)
	if err != nil || !run.Passed {
		t.Fatal(run, err)
	}
	store, err := cpsql.OpenSQLite(filepath.Join(dir, safeName(c.Name), "cp.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	full, err := Capture(t.Context(), store, c.Tenant, run.WorkID)
	if err != nil {
		t.Fatal(err)
	}
	root, err := store.GetWork(t.Context(), c.Tenant, run.WorkID)
	if err != nil {
		t.Fatal(err)
	}
	d, err := (experience.Source{Ledger: store}).Read(t.Context(), root, full.Frames[len(full.Frames)-1].At, true)
	if err != nil || d.RecoverySeconds == nil || len(d.Measurements) == 0 || len(d.Actions) != 1 || !d.Actions[0].Applied {
		t.Fatalf("missing outcome or action %+v %v", d, err)
	}
	var h History
	if err := json.Unmarshal(MarshalIndent(full), &h); err != nil {
		t.Fatal(err)
	}
	first, err := h.Until(0)
	if err != nil || len(first.Frames) == 0 || len(first.Frames) >= len(h.Frames) {
		t.Fatal(len(first.Frames), err)
	}
	var actions, outcomes bool
	for _, frame := range h.Frames {
		actions = actions || frame.Kind == "action.state_changed" && frame.Action != ""
		outcomes = outcomes || frame.Kind == "outcome.evaluated" && len(frame.Metrics) > 0
	}
	if !actions || !outcomes {
		t.Fatalf("missing facts: %v %v", actions, outcomes)
	}
	h.Frames[0].State = "changed"
	if _, err := h.Until(0); err == nil {
		t.Fatal("accepted changed data")
	}
}
