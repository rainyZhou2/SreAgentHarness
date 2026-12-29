package workbench

import (
	"bytes"
	"context"
	_ "embed"
	"fmt"
	"path/filepath"
	"slices"
	"strings"

	"go-sre-harness/internal/cpkit"
)

type CoverageProtocol struct {
	Version     int      `json:"schema_version"`
	Mode        string   `json:"mode"`
	Model       string   `json:"model"`
	Permission  string   `json:"permission"`
	Tools       []string `json:"tools"`
	Instruction string   `json:"instruction"`
	TimeoutMS   int64    `json:"timeout_ms"`
	Tokens      int      `json:"max_tokens"`
	Calls       int      `json:"max_tool_calls"`
	CostMicros  int64    `json:"budget_usd_micros"`
}

type coverageTask struct {
	ID       string `json:"id"`
	Class    string `json:"class"`
	Snapshot string `json:"snapshot"`
	UID      string `json:"uid"`
	Cutoff   int64  `json:"cutoff_ms"`
}

type coverageFact struct {
	TaskID    string `json:"task_id"`
	ID        string `json:"id"`
	UID       string `json:"uid"`
	Tool      string `json:"tool"`
	Kind      string `json:"kind"`
	Value     string `json:"value"`
	Event     int64  `json:"event_ms"`
	Available int64  `json:"available_ms"`
}

type coverageLabel struct {
	TaskID   string   `json:"task_id"`
	Status   string   `json:"status"`
	Cause    string   `json:"cause,omitempty"`
	Required []string `json:"required_ids,omitempty"`
}

type coverageInput struct {
	coverageTask
	Evidence []coverageFact `json:"evidence"`
	Digest   string         `json:"task_digest"`
}

type CoverageBatch struct {
	Protocol      CoverageProtocol `json:"protocol"`
	AdapterDigest string           `json:"adapter_digest"`
	Tasks         []coverageInput  `json:"tasks"`
}

type CoverageSuite struct {
	protocol CoverageProtocol
	order    []string
	tasks    map[string]coverageTask
	visible  map[string][]coverageFact
	labels   map[string]coverageLabel
	digest   string
}

type CoverageAdapter struct {
	Version      int      `json:"schema_version"`
	Name         string   `json:"name"`
	Revision     string   `json:"version"`
	SHA          string   `json:"source_sha256"`
	Classes      []string `json:"classes"`
	Minutes      *int     `json:"implementation_minutes"`
	TuningBudget int      `json:"tuning_budget_minutes"`
	Digest       string   `json:"-"`
	Lines        int      `json:"-"`
}

//go:embed coverage_runbook.go
var coverageSource string

//go:embed coverage_judge.go
var coverageJudgeSource string

type coverageManifest struct {
	Version int    `json:"schema_version"`
	Digest  string `json:"dataset_digest"`
}

func (a *CoverageAdapter) seal() {
	a.Digest = cpkit.MustHash(*a)
}

func readAdapter(source []byte, a CoverageAdapter) (CoverageAdapter, error) {
	if a.Version != 1 || !validCoverageName(a.Name) || !validCoverageName(a.Revision) || !coverageSet(a.Classes, 32) || a.TuningBudget < 0 || a.Minutes != nil && *a.Minutes < 0 || len(source) == 0 || cpkit.HashBytes(source) != a.SHA {
		return CoverageAdapter{}, invalid("invalid adapter metadata or source digest")
	}
	a.Lines = 1 + bytes.Count(bytes.TrimSuffix(source, []byte("\n")), []byte("\n"))
	a.seal()
	return a, nil
}

func LoadCoverageAdapter(file, source string) (CoverageAdapter, error) {
	var a CoverageAdapter
	if err := readTrialFile(file, &a); err != nil {
		return a, err
	}
	data, err := trialBytes(source)
	if err != nil {
		return a, err
	}
	return readAdapter(data, a)
}

func referenceAdapter() CoverageAdapter {
	src := []byte(coverageSource)
	a := CoverageAdapter{Version: 1, Name: "fixed-runbook", Revision: "1.0.0", SHA: cpkit.HashBytes(src), Classes: []string{"kubernetes", "serving"}}
	a.Lines = 1 + bytes.Count(bytes.TrimSuffix(src, []byte("\n")), []byte("\n"))
	a.seal()
	return a
}

func validCoverageName(value string) bool {
	return len(value) > 0 && len(value) <= 128 && strings.TrimSpace(value) == value && !strings.ContainsAny(value, "\x00\r\n\t")
}

func coverageSet(values []string, maxSize int) bool {
	if len(values) == 0 || len(values) > maxSize {
		return false
	}
	seen := map[string]bool{}
	for _, v := range values {
		if !validCoverageName(v) || seen[v] {
			return false
		}
		seen[v] = true
	}
	return true
}

func LoadCoverage(dir string) (*CoverageSuite, error) {
	var manifest coverageManifest
	var tasks []coverageTask
	var labels []coverageLabel
	var facts []coverageFact
	s := &CoverageSuite{tasks: map[string]coverageTask{}, visible: map[string][]coverageFact{}, labels: map[string]coverageLabel{}}
	for _, file := range []struct {
		name string
		dst  any
	}{{"manifest", &manifest}, {"protocol", &s.protocol}, {"tasks", &tasks}, {"evidence", &facts}, {"labels", &labels}} {
		if err := readTrialFile(filepath.Join(dir, file.name+".json"), file.dst); err != nil {
			return nil, fmt.Errorf("%s: %w", file.name, err)
		}
	}
	p := s.protocol
	if p.Version != 1 || p.Mode != "synthetic_read_only" || p.Model != "none" || p.Permission != "snapshot.target.read" || p.Instruction == "" || len(p.Instruction) > 4096 ||
		!coverageSet(p.Tools, 3) || p.TimeoutMS < 1 || p.TimeoutMS > 60000 || p.Tokens != 0 || p.Calls != 1 || p.CostMicros != 0 {
		return nil, invalid("unsupported read-only coverage protocol")
	}
	for _, tool := range p.Tools {
		if tool != "metrics.read" && tool != "traces.read" && tool != "events.read" {
			return nil, invalid("invalid coverage tool")
		}
	}
	if len(tasks) == 0 || len(tasks) > 1000 || len(labels) != len(tasks) || len(facts) > 50000 {
		return nil, invalid("invalid coverage dataset size")
	}
	for _, task := range tasks {
		if !validCoverageName(task.ID) || s.tasks[task.ID].ID != "" || !validCoverageName(task.Snapshot) || !validCoverageName(task.UID) || !validCoverageName(task.Class) || task.Cutoff < 1 {
			return nil, invalid("invalid or repeated task")
		}
		s.tasks[task.ID] = task
		s.order = append(s.order, task.ID)
	}
	ids := map[string]bool{}
	for _, f := range facts {
		task, ok := s.tasks[f.TaskID]
		if !ok || !validCoverageName(f.ID) || ids[f.ID] || !validCoverageName(f.Kind) || !validCoverageName(f.UID) || !validCoverageName(f.Tool) || f.Value == "" || len(f.Value) > 2048 || f.Event < 0 || f.Available < f.Event {
			return nil, invalid("invalid evidence identity or time")
		}
		ids[f.ID] = true
		if f.UID != task.UID || f.Event > task.Cutoff || f.Available > task.Cutoff || !slices.Contains(p.Tools, f.Tool) {
			continue
		}
		if len(s.visible[f.TaskID]) >= 256 {
			return nil, invalid("excessive evidence for task")
		}
		s.visible[f.TaskID] = append(s.visible[f.TaskID], f)
	}
	for _, label := range labels {
		if _, ok := s.tasks[label.TaskID]; !ok || s.labels[label.TaskID].TaskID != "" {
			return nil, invalid("missing or duplicate task label")
		}
		switch label.Status {
		case "diagnose":
			if !validCoverageName(label.Cause) || !coverageSet(label.Required, 32) {
				return nil, invalid("diagnosis needs a cause and supporting evidence")
			}
			for _, id := range label.Required {
				if !slices.ContainsFunc(s.visible[label.TaskID], func(f coverageFact) bool { return f.ID == id }) {
					return nil, invalid("label cites invisible evidence")
				}
			}
		case "abstain":
			if label.Cause != "" || len(label.Required) > 0 {
				return nil, invalid("abstention cannot imply a cause")
			}
		default:
			return nil, invalid("unknown expected outcome")
		}
		s.labels[label.TaskID] = label
	}
	s.digest = cpkit.MustHash(struct {
		Protocol CoverageProtocol
		Tasks    []coverageTask
		Facts    []coverageFact
		Labels   []coverageLabel
	}{p, tasks, facts, labels})
	if manifest.Version != 1 || s.digest != manifest.Digest {
		return nil, invalid("dataset does not match the preregistered manifest")
	}
	return s, nil
}

func (s *CoverageSuite) Inputs(ctx context.Context) (CoverageBatch, error) {
	b := CoverageBatch{Protocol: s.protocol, AdapterDigest: referenceAdapter().Digest}
	b.Protocol.Tools = slices.Clone(s.protocol.Tools)
	grader := cpkit.HashBytes([]byte(coverageJudgeSource))
	for _, id := range s.order {
		if err := ctx.Err(); err != nil {
			return CoverageBatch{}, err
		}
		item := coverageInput{coverageTask: s.tasks[id], Evidence: append([]coverageFact{}, s.visible[id]...)}
		item.Digest = cpkit.MustHash(struct {
			Protocol      CoverageProtocol
			Task          coverageInput
			Suite, Grader string
		}{b.Protocol, item, s.digest, grader})
		b.Tasks = append(b.Tasks, item)
	}
	return b, nil
}

func (s *CoverageSuite) AdapterInputs(ctx context.Context, a CoverageAdapter) (CoverageBatch, error) {
	if a.Digest != cpkit.MustHash(a) || a.Lines < 1 || a.Name == referenceAdapter().Name {
		return CoverageBatch{}, invalid("invalid adapter binding")
	}
	b, err := s.Inputs(ctx)
	if err != nil {
		return CoverageBatch{}, err
	}
	b.AdapterDigest = a.Digest
	eligible := referenceAdapter().Classes
	b.Tasks = slices.DeleteFunc(b.Tasks, func(input coverageInput) bool {
		return !slices.Contains(a.Classes, input.Class) || !slices.Contains(eligible, input.Class)
	})
	return b, nil
}
