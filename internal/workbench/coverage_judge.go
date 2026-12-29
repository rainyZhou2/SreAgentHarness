package workbench

import (
	"context"
	"slices"

	"go-sre-harness/internal/cpkit"
)

type CoverageObservation struct {
	TaskID        string   `json:"task_id"`
	TaskDigest    string   `json:"task_digest"`
	AdapterDigest string   `json:"adapter_digest"`
	Status        string   `json:"status"`
	UID           string   `json:"target_uid"`
	Cause         string   `json:"cause"`
	EvidenceIDs   []string `json:"evidence_ids"`
	ElapsedMicros *int64   `json:"elapsed_us"`
	ToolCalls     int      `json:"tool_calls"`
	Tokens        *int     `json:"tokens"`
	CostMicros    *int64   `json:"cost_usd_micros"`
}

type CoverageReport struct {
	GraderDigest  string           `json:"grader_digest"`
	Protocol      CoverageProtocol `json:"protocol"`
	DatasetDigest string           `json:"dataset_digest"`
	Scope         string           `json:"scope"`
	Common        int              `json:"common_tasks"`
	TaskIDs       []string         `json:"task_ids"`
	Excluded      []string         `json:"excluded_tasks"`
	Reference     CoverageMetrics  `json:"reference"`
	Candidate     *CoverageMetrics `json:"candidate,omitempty"`
}

type CoverageMetrics struct {
	Adapter           CoverageAdapter       `json:"adapter"`
	AdapterDigest     string                `json:"adapter_digest"`
	Lines             int                   `json:"source_lines"`
	Attempted         int                   `json:"attempted"`
	Missing           int                   `json:"missing"`
	IndependentPasses int                   `json:"label_passes"`
	VerifiedBudget    int                   `json:"passes_with_verified_budget"`
	CostMicros        *int64                `json:"total_cost_usd_micros"`
	Failures          []CoverageFailure     `json:"failures"`
	Results           []CoverageObservation `json:"observations"`
}

type CoverageFailure struct {
	TaskID   string   `json:"task_id"`
	Reason   string   `json:"reason"`
	Expected string   `json:"expected"`
	Cause    string   `json:"expected_cause,omitempty"`
	Required []string `json:"required_ids,omitempty"`
}

func LoadCoverageResults(path string) ([]CoverageObservation, error) {
	var rows []CoverageObservation
	if err := readTrialFile(path, &rows); err != nil {
		return nil, err
	}
	if len(rows) > 1000 {
		return nil, invalid("too many coverage results")
	}
	return rows, nil
}

func (s *CoverageSuite) Compare(ctx context.Context, a CoverageAdapter, rows []CoverageObservation) (CoverageReport, error) {
	b, err := s.Inputs(ctx)
	if err != nil {
		return CoverageReport{}, err
	}
	ref := referenceAdapter()
	report := CoverageReport{GraderDigest: cpkit.HashBytes([]byte(coverageJudgeSource)), Scope: "reference_only", Protocol: b.Protocol, DatasetDigest: s.digest, TaskIDs: []string{}, Excluded: []string{}}
	enabled := a.Digest != ""
	if !enabled && (a.Name != "" || len(rows) != 0) {
		return CoverageReport{}, invalid("results require a pinned adapter")
	}
	if enabled {
		if a.Digest != cpkit.MustHash(a) || a.Lines < 1 || a.Name == ref.Name {
			return CoverageReport{}, invalid("invalid adapter binding")
		}
		report.Scope = "synthetic_read_only"
	}
	var common []coverageInput
	for _, task := range b.Tasks {
		if !slices.Contains(ref.Classes, task.Class) || enabled && !slices.Contains(a.Classes, task.Class) {
			report.Excluded = append(report.Excluded, task.ID)
			continue
		}
		common = append(common, task)
		report.TaskIDs = append(report.TaskIDs, task.ID)
	}
	report.Common = len(common)
	if report.Common == 0 {
		report.Scope = "architecture_only"
	} else if enabled && len(rows) == 0 {
		report.Scope = "unmeasured"
	}
	b.Tasks = common
	report.Reference, err = s.scoreCoverage(ctx, b.Tasks, ref, b.Runbook())
	if err != nil {
		return CoverageReport{}, err
	}
	if enabled {
		candidate, err := s.scoreCoverage(ctx, b.Tasks, a, rows)
		if err != nil {
			return CoverageReport{}, err
		}
		report.Candidate = &candidate
	}
	return report, nil
}

func (s *CoverageSuite) scoreCoverage(ctx context.Context, inputs []coverageInput, a CoverageAdapter, rows []CoverageObservation) (CoverageMetrics, error) {
	m := CoverageMetrics{Adapter: a, AdapterDigest: a.Digest, Lines: a.Lines, Failures: []CoverageFailure{}, Results: []CoverageObservation{}}
	submitted := map[string]CoverageObservation{}
	bindings := map[string]string{}
	for _, item := range inputs {
		bindings[item.ID] = item.Digest
	}
	for _, r := range rows {
		if _, seen := submitted[r.TaskID]; seen || r.TaskID == "" || r.TaskDigest == "" || bindings[r.TaskID] != r.TaskDigest || r.AdapterDigest != a.Digest {
			return m, invalid("foreign, duplicate or unbound coverage result")
		}
		if len(r.UID) > 128 || len(r.Cause) > 128 || len(r.Status) > 32 || len(r.EvidenceIDs) > 32 || r.CostMicros != nil && (*r.CostMicros < 0 || *r.CostMicros > 1<<50) {
			return m, invalid("invalid coverage result bounds")
		}
		submitted[r.TaskID] = r
	}
	known := len(inputs) > 0
	total := int64(0)
	for _, item := range inputs {
		if err := ctx.Err(); err != nil {
			return m, err
		}
		r, found := submitted[item.ID]
		label := s.labels[item.ID]
		reason := "missing_result"
		if found {
			m.Attempted++
			m.Results = append(m.Results, r)
			reason = coverageFailure(s.protocol, item, label, r)
		} else {
			m.Missing++
		}
		if r.CostMicros == nil {
			known = false
		} else {
			total += *r.CostMicros
		}
		if reason != "" {
			m.Failures = append(m.Failures, CoverageFailure{TaskID: item.ID, Reason: reason, Expected: label.Status, Cause: label.Cause, Required: slices.Clone(label.Required)})
			continue
		}
		m.IndependentPasses++
		if r.CostMicros != nil {
			m.VerifiedBudget++
		}
	}
	if known {
		m.CostMicros = &total
	}
	return m, nil
}

func coverageFailure(p CoverageProtocol, item coverageInput, label coverageLabel, r CoverageObservation) string {
	switch r.Status {
	case "timeout", "error", "refused", "cancelled", "invalid_output":
		return r.Status
	case "diagnose", "abstain":
	default:
		return "unknown_status"
	}
	if r.ElapsedMicros == nil || *r.ElapsedMicros < 0 || r.Tokens == nil || *r.Tokens < 0 || r.ToolCalls < 1 {
		return "missing_measurement"
	}
	if *r.ElapsedMicros > p.TimeoutMS*1000 {
		return "timeout"
	}
	if *r.Tokens > p.Tokens || r.ToolCalls > p.Calls || r.CostMicros != nil && *r.CostMicros > p.CostMicros {
		return "budget_exceeded"
	}
	if r.Status == "abstain" {
		if r.UID != "" || r.Cause != "" || len(r.EvidenceIDs) != 0 {
			return "invalid_abstention"
		}
		if label.Status != "abstain" {
			return "missed_diagnosis"
		}
		return ""
	}
	if !coverageSet(r.EvidenceIDs, 32) {
		return "invalid_citations"
	}
	for _, id := range r.EvidenceIDs {
		if !slices.ContainsFunc(item.Evidence, func(e coverageFact) bool { return e.ID == id }) {
			return "unavailable_evidence"
		}
	}
	if label.Status == "abstain" {
		return "unsupported_claim"
	}
	if r.UID != item.UID {
		return "wrong_target"
	}
	if r.Cause != label.Cause {
		return "wrong_cause"
	}
	for _, id := range label.Required {
		if !slices.Contains(r.EvidenceIDs, id) {
			return "missing_evidence"
		}
	}
	if len(r.EvidenceIDs) != len(label.Required) {
		return "extraneous_evidence"
	}
	return ""
}
