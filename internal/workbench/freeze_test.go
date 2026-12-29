package workbench

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"go-sre-harness/internal/cpkit"
)

func TestFreezeIncidentComponentsAndBinding(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	policy := FreezePolicy{Cutoff: t0, Lookback: cpkit.Duration(time.Hour), Embargo: cpkit.Duration(time.Hour), Tools: cpkit.HashBytes([]byte("tools")), Labels: cpkit.HashBytes([]byte("labels")), Scoring: cpkit.HashBytes([]byte("rules"))}
	item := func(name string, offset int, refs ...string) Case {
		start := t0.Add(time.Duration(offset) * time.Hour)
		end := start.Add(time.Minute)
		cut := cpkit.Duration(30 * time.Second)
		return Case{Name: name, Start: start, Metadata: &CaseMetadata{IncidentBatch: name, Related: refs, IncidentEnd: &end, EvidenceCutoff: &cut}}
	}
	cases := []Case{item("old", -2, "work:A"), item("bridge", 3, "work:A", "change:9"), item("later", 4, "change:9"), item("train", -3), item("boundary", 1), item("held", 2, "injection:q"), item("alias", 4, "injection:q")}
	f, err := freezeCases(cases, policy)
	if err != nil {
		t.Fatal(err)
	}
	if f.Train != 1 || f.Quarantined != 4 || len(f.Holdout) != 2 || f.Holdout["held"] == "" || f.Holdout["held"] != f.Holdout["alias"] {
		t.Fatalf("%+v", f)
	}
	slices.Reverse(cases)
	other, err := freezeCases(cases, policy)
	if err != nil || other.Digest != f.Digest {
		t.Fatalf("order dependence %v", err)
	}
	cases[0].Description = "modified"
	changed, err := freezeCases(cases, policy)
	if err != nil || changed.Digest == f.Digest {
		t.Fatal("missing content binding")
	}
	index := filepath.Join(t.TempDir(), "index.json")
	if _, err := f.write(index); err != nil {
		t.Fatal(err)
	}
	if _, err := f.write(index); err == nil {
		t.Fatal("overwrote freeze")
	}
	b, err := os.ReadFile(index)
	if err != nil {
		t.Fatal(err)
	}
	m := trialManifest{Dataset: cpkit.HashBytes(b), Trials: []sealedTrial{{Case: "held", Group: f.Holdout["held"]}, {Case: "alias", Group: f.Holdout["alias"]}}}
	if err := bindDataset(m, index); err != nil {
		t.Fatal(err)
	}
	for _, x := range []sealedTrial{{Case: "train", Group: f.Holdout["held"]}, {Case: "alias", Group: "forged"}, {Case: "held", Group: f.Holdout["held"]}} {
		m.Trials[1] = x
		if err := bindDataset(m, index); err == nil {
			t.Fatal("accepted cross-set, forged group or incomplete holdout")
		}
	}
	if err := bindDataset(m, ""); err == nil {
		t.Fatal("missing index")
	}
	m.Trials[1] = sealedTrial{Case: "alias", Group: f.Holdout["alias"]}
	f.Train++
	data, _ := json.Marshal(f)
	if err := os.WriteFile(index, data, 0600); err != nil {
		t.Fatal(err)
	}
	if err := bindDataset(m, index); err == nil {
		t.Fatal("accepted changed freeze")
	}
	policy.Embargo--
	if _, err := freezeCases(cases, policy); err == nil {
		t.Fatal("embargo too short")
	}
	policy.Embargo++
	if _, err := freezeCases(append(cases, cases[0]), policy); err == nil {
		t.Fatal("duplicate case accepted")
	}
	cases[0].Metadata.IncidentEnd = nil
	if _, err := freezeCases(cases, policy); err == nil {
		t.Fatal("missing interval")
	}
}

func TestRegionalSplitRejectsTransitiveLeakage(t *testing.T) {
	var cases []Case
	for i, refs := range [][]string{{"work:a"}, {"work:a", "work:b"}, {"work:b"}} {
		name := string(rune('a' + i))
		cases = append(cases, Case{Name: name, Metadata: &CaseMetadata{IncidentBatch: name, Related: refs, Region: name}})
	}
	if _, err := SplitDataset(cases, SplitOptions{By: SplitByRegion, HoldoutValues: []string{"c"}}); err == nil {
		t.Fatal("regional leak")
	}
}
