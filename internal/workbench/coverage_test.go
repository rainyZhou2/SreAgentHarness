package workbench

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func publicSuite(t *testing.T) *CoverageSuite {
	t.Helper()
	suite, err := LoadCoverage("../../bench/public")
	if err != nil {
		t.Fatal(err)
	}
	return suite
}

func TestCoverageOnlyExportsVisibleEvidence(t *testing.T) {
	suite := publicSuite(t)
	batch, err := suite.Inputs(t.Context())
	if err != nil || len(batch.Tasks) != 8 {
		t.Fatalf("inputs=%d err=%v", len(batch.Tasks), err)
	}
	data, _ := json.Marshal(batch)
	for _, fragment := range []string{"future-sentinel", "foreign-sentinel", "hidden-sentinel", "oracle", "required_ids"} {
		if bytes.Contains(data, []byte(fragment)) {
			t.Fatalf("export leaked %s", fragment)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := suite.Inputs(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel=%v", err)
	}
}

func TestCoverageComparesOnlyPreregisteredIntersection(t *testing.T) {
	suite := publicSuite(t)
	plan, err := LoadCoverageAdapter("../../bench/public/adapter.json", "../../bench/public/controller.py")
	if err != nil {
		t.Fatal(err)
	}
	batch, err := suite.Inputs(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	rows := batch.Runbook()
	for i := range rows {
		rows[i].AdapterDigest = plan.Digest
	}
	rows = slices.DeleteFunc(rows, func(r CoverageObservation) bool { return !slices.Contains(plan.Classes, suite.tasks[r.TaskID].Class) })
	if len(rows) != 6 {
		t.Fatalf("coverage=%v", rows)
	}
	rows[0].EvidenceIDs = []string{"next-day"}
	rows[1].Status = "timeout"
	rows = rows[:5]
	report, err := suite.Compare(t.Context(), plan, rows)
	if err != nil {
		t.Fatal(err)
	}
	if report.Common != 6 || len(report.Excluded) != 2 || report.Reference.Attempted != 6 || report.Candidate.Attempted != 5 || report.Candidate.Missing != 1 || report.Candidate.CostMicros != nil || report.Candidate.VerifiedBudget != 0 {
		t.Fatalf("report=%+v", report)
	}
	for _, reason := range []string{"unavailable_evidence", "timeout", "missing_result"} {
		if !slices.ContainsFunc(report.Candidate.Failures, func(f CoverageFailure) bool { return f.Reason == reason }) {
			t.Fatalf("missing %s: %v", reason, report.Candidate.Failures)
		}
	}
	if _, err := suite.Compare(t.Context(), plan, append(rows, rows[0])); err == nil {
		t.Fatal("duplicate submission accepted")
	}
	rows[0].TaskDigest = rows[1].TaskDigest
	if _, err := suite.Compare(t.Context(), plan, rows); err == nil {
		t.Fatal("cross-snapshot output accepted")
	}
}

func TestCoverageBindingAndEmptyIntersection(t *testing.T) {
	suite := publicSuite(t)
	if _, err := LoadCoverageAdapter("../../bench/public/adapter.json", "../../bench/public/tasks.json"); err == nil {
		t.Fatal("adapter digest not checked")
	}
	plan, err := LoadCoverageAdapter("../../bench/public/adapter.json", "../../bench/public/controller.py")
	if err != nil {
		t.Fatal(err)
	}
	plan.Classes = []string{"unsupported"}
	plan.seal()
	report, err := suite.Compare(t.Context(), plan, nil)
	if err != nil || report.Common != 0 || report.Scope != "architecture_only" || report.Reference.IndependentPasses != 0 {
		t.Fatalf("invalid empty intersection=%+v %v", report, err)
	}
	plan.Classes = []string{"kubernetes"}
	if _, err := suite.Compare(t.Context(), plan, nil); err == nil {
		t.Fatal("plan was mutated after sealing")
	}
}

func TestCoverageRunbookAbstainsOnConflictsAndReportsKnownFailure(t *testing.T) {
	suite := publicSuite(t)
	report, err := suite.Compare(t.Context(), CoverageAdapter{}, nil)
	if err != nil || report.Candidate != nil || report.Scope != "reference_only" || report.Reference.IndependentPasses != 7 || report.Reference.Missing != 0 || len(report.Reference.Failures) != 1 || report.Reference.Failures[0].TaskID != "s02" {
		t.Fatalf("public suite=%+v %v", report, err)
	}
	if report.Reference.CostMicros != nil || report.Reference.Adapter.Minutes != nil {
		t.Fatal("missing measurements were imputed")
	}
}

func TestCoverageStrictJSONAndMissingMeter(t *testing.T) {
	path := filepath.Join(t.TempDir(), "results.json")
	if err := os.WriteFile(path, []byte(`[{"task_id":"fake","task_id":"k01"}]`), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadCoverageResults(path); err == nil {
		t.Fatal("duplicate key accepted")
	}
	suite := publicSuite(t)
	plan, err := LoadCoverageAdapter("../../bench/public/adapter.json", "../../bench/public/controller.py")
	if err != nil {
		t.Fatal(err)
	}
	batch, err := suite.Inputs(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	rows := batch.Runbook()[:6]
	for i := range rows {
		rows[i].AdapterDigest = plan.Digest
		cost := int64(0)
		rows[i].CostMicros = &cost
	}
	rows[0].ElapsedMicros = nil
	rows[1].ToolCalls++
	report, err := suite.Compare(t.Context(), plan, rows)
	if err != nil {
		t.Fatal(err)
	}
	if report.Candidate.VerifiedBudget != 4 || report.Candidate.IndependentPasses != 4 || report.Candidate.CostMicros == nil || *report.Candidate.CostMicros != 0 {
		t.Fatalf("metrics=%+v", report.Candidate)
	}
}

func TestCoverageManifestRejectsEditedTruthBeforeScoring(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"protocol", "tasks", "labels", "evidence", "manifest"} {
		data, err := os.ReadFile(filepath.Join("../../bench/public", name+".json"))
		if err != nil {
			t.Fatal(err)
		}
		if name == "labels" {
			data = bytes.Replace(data, []byte("memory_limit"), []byte("alternative"), 1)
		}
		if err := os.WriteFile(filepath.Join(dir, name+".json"), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := LoadCoverage(dir); err == nil {
		t.Fatal("accepted unregistered grading labels")
	}
}
