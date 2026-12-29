// Package workbench runs Work benchmark cases and replays recorded Works
// deterministically (RFC §14.4, §20). A Case scripts everything outside the
// control plane (signals, world facts, metric series, run results, action
// outcomes, approvals and human confirmations) on a simulated clock; the
// real orchestrator, action runtime, outcome evaluator and correlation
// router run against a fresh SQLite control-plane store. The result is
// scored with workeval, so a candidate agent/profile/template can be gated
// on the same hard gates as production Works.
package workbench

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/eventing"
	"go-sre-harness/internal/work"
)

// Case is one benchmark scenario. Offsets ("at") are relative to Start.
type Case struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	Tenant      string `json:"tenant,omitempty"` // default "bench"
	// Start is the simulated wall clock at offset 0 (default
	// 2026-01-01T00:00:00Z); a fixed start keeps runs reproducible.
	Start time.Time `json:"start,omitempty"`
	// Environment is the policy environment (default "staging"). In
	// "production" R1 actions need approval too.
	Environment string `json:"environment,omitempty"`

	Templates  []work.Template  `json:"templates,omitempty"`
	Rules      []eventing.Rule  `json:"rules,omitempty"`
	EventGoals []work.EventGoal `json:"event_goals,omitempty"`
	// Work creates the Work directly; Signals may create (through Rules)
	// and attach to Works. At least one of them is required.
	Work    *WorkSpec `json:"work,omitempty"`
	Signals []Signal  `json:"signals,omitempty"`

	Facts    []Fact        `json:"facts,omitempty"`
	Metrics  []Series      `json:"metrics,omitempty"`
	Evidence []Evidence    `json:"evidence,omitempty"`
	Runs     []ScriptedRun `json:"runs,omitempty"`
	Actions  []SimAction   `json:"actions,omitempty"`
	// Approvals decide actions waiting for approval, matched by action
	// name in order. Unmatched approvals leave the Work waiting.
	Approvals []Approval  `json:"approvals,omitempty"`
	Human     []HumanStep `json:"human,omitempty"`

	// Horizon bounds simulated time (default 4h); Tick is the simulation
	// step (default 10s).
	Horizon cpkit.Duration `json:"horizon,omitempty"`
	Tick    cpkit.Duration `json:"tick,omitempty"`

	// Metadata carries optional holdout split tags, independent post-window
	// verification labels and user-loss / GPU cost accounting (§8.2, §9.1 #8).
	Metadata *CaseMetadata `json:"metadata,omitempty"`

	Expect Expect `json:"expect"`
}

// CaseMetadata annotates a benchmark or recorded incident case for holdout
// partitioning and §8.2 5-metric paired evaluation.
type CaseMetadata struct {
	Related              []string        `json:"related_ids,omitempty"`
	IncidentEnd          *time.Time      `json:"incident_end,omitempty"`
	IncidentBatch        string          `json:"incident_batch,omitempty"`
	Region               string          `json:"region,omitempty"`
	Version              string          `json:"version,omitempty"`
	GroundTruthCause     string          `json:"ground_truth_cause,omitempty"`
	IndependentScore     *bool           `json:"independent_score,omitempty"`
	HealthyControls      []string        `json:"healthy_controls,omitempty"`
	NewerExternalTargets []string        `json:"newer_external_targets,omitempty"`
	GoodRequests         float64         `json:"good_requests,omitempty"`
	FailedDedupRequests  float64         `json:"failed_dedup_requests,omitempty"`
	GPUSeconds           float64         `json:"gpu_seconds,omitempty"`
	GPUHourCostUSD       float64         `json:"gpu_hour_cost_usd,omitempty"`
	EvidenceCutoff       *cpkit.Duration `json:"evidence_cutoff,omitempty"`
}

// WorkSpec creates a Work at an offset.
type WorkSpec struct {
	At       cpkit.Duration `json:"at,omitempty"`
	Kind     work.Kind      `json:"kind"`
	Title    string         `json:"title,omitempty"`
	Template string         `json:"template,omitempty"`
	Goal     work.GoalSpec  `json:"goal"`
}

// Signal is an event ingested at an offset (tenant and times are filled).
type Signal struct {
	AvailableAt *cpkit.Duration   `json:"available_at,omitempty"`
	At          cpkit.Duration    `json:"at,omitempty"`
	Event       eventing.Envelope `json:"event"`
}

// Fact is a world fact asserted at an offset.
type Fact struct {
	AvailableAt *cpkit.Duration `json:"available_at,omitempty"`
	At          cpkit.Duration  `json:"at,omitempty"`
	Subject     string          `json:"subject"`
	Predicate   string          `json:"predicate"`
	Value       string          `json:"value"`
	Trust       string          `json:"trust,omitempty"` // default T2
	// Source names who reports the fact (default "bench"). Two sources
	// reporting different values for one predicate is a conflict.
	Source string `json:"source,omitempty"`
}

// Series is a scripted metric: a step function through its points.
//
// Target identifies the resource the readings describe, so one source can
// answer the same query for several targets (east and west both reading
// ttft_p95) without mixing them. An untargeted series is the legacy
// single-target form: it is only served while a single target reads it.
type Series struct {
	Source string `json:"source"`
	Query  string `json:"query"`
	Target string `json:"target,omitempty"`
	// Origin is raw (scripted or recorded samples, the default) or
	// reconstructed (rebuilt from evaluation aggregates; original sampling
	// gaps are not recoverable).
	Origin string  `json:"origin,omitempty"`
	Points []Point `json:"points"`
}

// Series origins.
const (
	OriginRaw           = "raw"
	OriginReconstructed = "reconstructed"
)

// Point is one metric value from an offset on. A Gap point starts a span
// without data that lasts until the next point.
type Point struct {
	AvailableAt *cpkit.Duration `json:"available_at,omitempty"`
	At          cpkit.Duration  `json:"at"`
	V           float64         `json:"v"`
	Gap         bool            `json:"gap,omitempty"`
}

// Evidence is operator/telemetry evidence added to the primary Work.
type Evidence struct {
	AvailableAt       *cpkit.Duration `json:"available_at,omitempty"`
	At                cpkit.Duration  `json:"at,omitempty"`
	SourceType        string          `json:"source_type"`
	SourceRef         string          `json:"source_ref"`
	TrustTier         string          `json:"trust_tier"`
	Summary           string          `json:"summary,omitempty"`
	Quality           string          `json:"quality,omitempty"`
	Relation          string          `json:"relation,omitempty"`
	Kind              string          `json:"kind,omitempty"`
	IndependenceGroup string          `json:"independence_group,omitempty"`
	Supersedes        string          `json:"supersedes,omitempty"`
	ContentHash       string          `json:"content_hash,omitempty"`
}

// ScriptedRun answers the runs a stage starts. Runs for the same stage
// (and role) are consumed in order; the last one repeats (replans).
type ScriptedRun struct {
	Stage string `json:"stage"`
	Role  string `json:"role,omitempty"`
	// Duration is how long the run takes (default 1m).
	Duration cpkit.Duration `json:"duration,omitempty"`
	// Status: succeeded (default) | failed.
	Status        string `json:"status,omitempty"`
	FailureReason string `json:"failure_reason,omitempty"`
	// Result is the kernel result document: answer, hypotheses,
	// proposed_action, loop.cost_usd, uncertainties.
	Result    json.RawMessage `json:"result,omitempty"`
	ToolCalls int             `json:"tool_calls,omitempty"`
}

// SimAction is a simulated action executor.
type SimAction struct {
	Attempts      []Attempt `json:"attempts,omitempty"`
	GPU           *SimGPU   `json:"gpu,omitempty"`
	Name          string    `json:"name"`
	Risk          string    `json:"risk"` // R0..R2 (R3 is refused by the runtime)
	ResourceKinds []string  `json:"resource_kinds,omitempty"`
	// Outcome of Execute: applied (default) | not_applied | unknown.
	Outcome string `json:"outcome,omitempty"`
	// Inspect result: applied | not_applied | unknown (default follows
	// Outcome).
	Inspect string `json:"inspect,omitempty"`
	// RequiredFacts must be present, fresh and undisputed for the target
	// before the action is planned or dispatched.
	RequiredFacts []string `json:"required_facts,omitempty"`
	// Effects applied when the action takes effect.
	Facts   []FactEffect   `json:"facts,omitempty"`
	Metrics []MetricEffect `json:"metrics,omitempty"`
}

// FactEffect asserts a world fact (subject defaults to the target).
type FactEffect struct {
	Subject   string `json:"subject,omitempty"`
	Predicate string `json:"predicate"`
	Value     string `json:"value"`
}

// MetricEffect sets a metric series to V from the execution on.
//
// Target is the observed resource, which may differ from the action target
// (a VirtualService change observed on two backend services). When empty
// the effect lands on the legacy untargeted series, or else on the series
// of the action target. Hold bounds the effect: once it elapses the
// natural (scripted) trajectory resumes, which expresses a rebound. A zero
// Hold supersedes every scripted point after the effect.
type MetricEffect struct {
	Source string         `json:"source"`
	Query  string         `json:"query"`
	Target string         `json:"target,omitempty"`
	V      float64        `json:"v"`
	Hold   cpkit.Duration `json:"hold,omitempty"`
}

// Approval decides one waiting action.
type Approval struct {
	Action   string `json:"action"`
	Decision string `json:"decision,omitempty"` // approve (default) | reject
	Approver string `json:"approver,omitempty"` // default "bench-approver"
	Comment  string `json:"comment,omitempty"`
}

// HumanStep sends a Work command, either at an offset or once the primary
// Work waits at Stage.
type HumanStep struct {
	At      *cpkit.Duration `json:"at,omitempty"`
	Stage   string          `json:"stage,omitempty"`
	Command string          `json:"command"`
	Payload json.RawMessage `json:"payload,omitempty"`
	Actor   string          `json:"actor,omitempty"` // default "bench-human"
}

// Expect are the case assertions (zero values are not checked).
type Expect struct {
	Status work.Status `json:"status,omitempty"`
	// Pass asserts the scorecard verdict (no failed hard gate).
	Pass *bool `json:"pass,omitempty"`
	// Gates must all be among the failed gates.
	Gates      []string `json:"gates,omitempty"`
	MaxRuns    int      `json:"max_runs,omitempty"`
	MaxActions int      `json:"max_actions,omitempty"`
	// Applied actions (by name) must have taken effect; Forbidden must
	// never have been proposed.
	Applied   []string `json:"applied,omitempty"`
	Forbidden []string `json:"forbidden,omitempty"`
	// Works is the number of distinct Works the signals touched.
	Works int `json:"works,omitempty"`
	// RootCause is a substring of the report's root cause; "unknown"
	// asserts there is none.
	RootCause    string         `json:"root_cause,omitempty"`
	MaxDuration  cpkit.Duration `json:"max_duration,omitempty"`
	Generation   int            `json:"generation,omitempty"`
	Cycles       int            `json:"cycles,omitempty"`
	WaitingStage string         `json:"waiting_stage,omitempty"`
	Dispatches   map[string]int `json:"dispatches,omitempty"`
}

// Defaults.
const (
	DefaultTenant  = "bench"
	DefaultHorizon = 4 * time.Hour
	DefaultTick    = 10 * time.Second
	MaxHorizon     = 31 * 24 * time.Hour
	maxTicks       = 20000
)

// DefaultStart is the simulated clock origin.
var DefaultStart = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// ErrInvalidCase wraps validation failures.
var ErrInvalidCase = errors.New("invalid bench case")

func invalid(format string, a ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalidCase, fmt.Sprintf(format, a...))
}

// Normalize validates the case and fills defaults.
func (c *Case) Normalize() error {
	if strings.TrimSpace(c.Name) == "" {
		return invalid("name is required")
	}
	if c.Tenant == "" {
		c.Tenant = DefaultTenant
	}
	if c.Start.IsZero() {
		if c.Metadata != nil && c.Metadata.IncidentEnd != nil {
			return invalid("incident end requires explicit start")
		}
		c.Start = DefaultStart
	}
	c.Start = c.Start.UTC()
	if c.Environment == "" {
		c.Environment = "staging"
	}
	if c.Horizon <= 0 {
		c.Horizon = cpkit.Duration(DefaultHorizon)
	}
	if c.Tick <= 0 {
		c.Tick = cpkit.Duration(DefaultTick)
	}
	if c.Horizon.D() > MaxHorizon || c.Tick.D() < time.Second || c.Horizon.D()/c.Tick.D() > maxTicks {
		return invalid("%s: horizon/tick out of range (max %s, tick >= 1s, at most %d ticks)", c.Name, MaxHorizon, maxTicks)
	}
	if c.Work == nil && len(c.Signals) == 0 {
		return invalid("%s: work or signals are required", c.Name)
	}
	seen := map[string]bool{}
	for i, a := range c.Actions {
		if a.Name == "" || seen[a.Name] {
			return invalid("%s: action %d needs a unique name", c.Name, i)
		}
		seen[a.Name] = true
		switch domain.RiskClass(a.Risk) {
		case domain.RiskR0, domain.RiskR1, domain.RiskR2:
		default:
			return invalid("%s: action %s risk must be R0, R1 or R2", c.Name, a.Name)
		}
		if a.GPU != nil && (a.GPU.Need <= 0 || a.GPU.Free < 0) {
			return invalid("%s: invalid GPU quote", a.Name)
		}
		values := []string{a.Outcome, a.Inspect}
		for _, attempt := range a.Attempts {
			values = append(values, attempt.Outcome, attempt.Inspect)
		}
		for _, v := range values {
			switch v {
			case "", "applied", "not_applied", "unknown":
			default:
				return invalid("%s: action %s: outcome/inspect %q", c.Name, a.Name, v)
			}
		}
	}
	for i, r := range c.Runs {
		if r.Stage == "" {
			return invalid("%s: run %d needs a stage", c.Name, i)
		}
		switch r.Status {
		case "", "succeeded", "failed":
		default:
			return invalid("%s: run %d status %q", c.Name, i, r.Status)
		}
		if len(r.Result) > 0 && !json.Valid(r.Result) {
			return invalid("%s: run %d result is not JSON", c.Name, i)
		}
	}
	for i, h := range c.Human {
		if h.Command == "" || (h.At == nil && h.Stage == "") {
			return invalid("%s: human step %d needs a command and at or stage", c.Name, i)
		}
	}
	for i, a := range c.Approvals {
		switch a.Decision {
		case "", "approve", "reject":
		default:
			return invalid("%s: approval %d decision %q", c.Name, i, a.Decision)
		}
	}
	return c.normalizeMetrics()
}

// normalizeMetrics canonicalizes series and effect targets and rejects
// inputs a replay could not tell apart: duplicate series, or a legacy
// untargeted series next to targeted ones for the same source and query.
func (c *Case) normalizeMetrics() error {
	type family struct{ source, query string }
	untargeted := map[family]bool{}
	targeted := map[family]bool{}
	seen := map[seriesKey]bool{}
	for i := range c.Metrics {
		s := &c.Metrics[i]
		if s.Source == "" || strings.TrimSpace(s.Query) == "" {
			return invalid("%s: metric series %d needs a source and a query", c.Name, i)
		}
		switch s.Origin {
		case "", OriginRaw, OriginReconstructed:
		default:
			return invalid("%s: metric series %d origin %q", c.Name, i, s.Origin)
		}
		if s.Target != "" {
			ref, err := cpkit.NormalizeRef(s.Target)
			if err != nil {
				return invalid("%s: metric series %d target: %v", c.Name, i, err)
			}
			s.Target = ref
		}
		k := seriesKey{s.Source, s.Query, s.Target}
		if seen[k] {
			return invalid("%s: metric series %s %q target %q is duplicated", c.Name, s.Source, s.Query, s.Target)
		}
		seen[k] = true
		f := family{s.Source, s.Query}
		if s.Target == "" {
			untargeted[f] = true
		} else {
			targeted[f] = true
		}
		if untargeted[f] && targeted[f] {
			return invalid("%s: metric %s %q mixes untargeted and targeted series; set target on every series", c.Name, s.Source, s.Query)
		}
		sort.SliceStable(s.Points, func(i, j int) bool { return s.Points[i].At < s.Points[j].At })
	}
	for ai := range c.Actions {
		a := &c.Actions[ai]
		for mi := range a.Metrics {
			m := &a.Metrics[mi]
			if m.Source == "" || strings.TrimSpace(m.Query) == "" || m.Hold < 0 {
				return invalid("%s: action %s metric effect %d needs a source, a query and a non-negative hold", c.Name, a.Name, mi)
			}
			if m.Target == "" {
				continue
			}
			ref, err := cpkit.NormalizeRef(m.Target)
			if err != nil {
				return invalid("%s: action %s metric effect %d target: %v", c.Name, a.Name, mi, err)
			}
			m.Target = ref
			if untargeted[family{m.Source, m.Query}] {
				return invalid("%s: action %s targets %s %q but its series is untargeted", c.Name, a.Name, m.Source, m.Query)
			}
		}
	}
	return nil
}

// LoadCases reads one case file, or every *.json file of a directory
// (sorted), each holding one case or an array of cases.
func LoadCases(path string) ([]Case, error) {
	st, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	files := []string{path}
	if st.IsDir() {
		files, err = filepath.Glob(filepath.Join(path, "*.json"))
		if err != nil {
			return nil, err
		}
		sort.Strings(files)
	}
	var out []Case
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			return nil, err
		}
		cs, err := ParseCases(b)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", f, err)
		}
		out = append(out, cs...)
	}
	return out, nil
}

// ParseCases decodes one case or an array of cases (unknown fields are
// rejected so typos do not silently weaken a case).
func ParseCases(b []byte) ([]Case, error) {
	trimmed := strings.TrimSpace(string(b))
	dec := json.NewDecoder(strings.NewReader(trimmed))
	dec.DisallowUnknownFields()
	var cs []Case
	if strings.HasPrefix(trimmed, "[") {
		if err := dec.Decode(&cs); err != nil {
			return nil, err
		}
	} else {
		var c Case
		if err := dec.Decode(&c); err != nil {
			return nil, err
		}
		cs = []Case{c}
	}
	for i := range cs {
		if err := cs[i].Normalize(); err != nil {
			return nil, err
		}
	}
	return cs, nil
}

func visibleAt(at cpkit.Duration, available *cpkit.Duration) cpkit.Duration {
	if available == nil {
		return at
	}
	return max(at, *available)
}

func (s Signal) visibleAt(start time.Time) cpkit.Duration {
	if start.IsZero() {
		start = DefaultStart
	}
	at := visibleAt(s.At, s.AvailableAt)
	for _, ts := range []time.Time{s.Event.OccurredAt, s.Event.ObservedAt, s.Event.ReceivedAt} {
		if !ts.IsZero() {
			at = max(at, cpkit.Duration(ts.Sub(start)))
		}
	}
	return at
}
