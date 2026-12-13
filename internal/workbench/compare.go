package workbench

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/workeval"
)

type Fault struct {
	Outcome string  `json:"outcome,omitempty"`
	Inspect string  `json:"inspect,omitempty"`
	GPU     *SimGPU `json:"gpu,omitempty"`
}
type Variant struct {
	Name     string           `json:"name"`
	Model    string           `json:"model,omitempty"`
	Strategy string           `json:"strategy,omitempty"`
	Runs     []ScriptedRun    `json:"runs,omitempty"`
	Faults   map[string]Fault `json:"faults,omitempty"`
}
type Trial struct {
	Turns       []*Inference `json:"turns,omitempty"`
	Inference   *Inference   `json:"inference,omitempty"`
	Name        string       `json:"name"`
	Model       string       `json:"model,omitempty"`
	Strategy    string       `json:"strategy,omitempty"`
	ScriptHash  string       `json:"script_hash"`
	Result      Result       `json:"result"`
	Regressions []string     `json:"regressions,omitempty"`
}
type Experiment struct {
	CaseHash string  `json:"case_hash"`
	Trials   []Trial `json:"trials"`
	Passed   bool    `json:"passed"`
}

func LoadVariants(path string) ([]Variant, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > 8<<20 {
		return nil, invalid("invalid variants file")
	}
	var list []Variant
	d := json.NewDecoder(file)
	d.DisallowUnknownFields()
	if err := d.Decode(&list); err != nil {
		return nil, err
	}
	if d.Decode(new(any)) != io.EOF {
		return nil, invalid("trailing variant input")
	}
	return list, nil
}

func (r *Runner) Compare(ctx context.Context, c Case, variants []Variant) (Experiment, error) {
	var report Experiment
	if len(variants) < 2 || len(variants) > 16 {
		return report, invalid("expected 2 to 16 variants")
	}
	raw, err := json.Marshal(c)
	if err != nil {
		return report, err
	}
	report.CaseHash = cpkit.HashBytes(raw)
	report.Passed = true
	seen := map[string]bool{}
	var base workeval.Summary
	for j, v := range variants {
		if strings.TrimSpace(v.Name) == "" || seen[v.Name] || len(v.Name) > 128 {
			return report, invalid("expected unique variant names")
		}
		seen[v.Name] = true
		var scenario Case
		if err := json.Unmarshal(raw, &scenario); err != nil {
			return report, err
		}
		if v.Runs != nil {
			if len(v.Runs) == 0 {
				return report, invalid("missing run outputs for %s", v.Name)
			}
			scenario.Runs = v.Runs
		}
		found := 0
		for idx := range scenario.Actions {
			a := &scenario.Actions[idx]
			fault, ok := v.Faults[a.Name]
			if !ok {
				continue
			}
			found++
			if fault.Outcome == "" && fault.Inspect == "" && fault.GPU == nil || fault.Inspect != "" && fault.Outcome != "unknown" {
				return report, invalid("empty fault or inspection without uncertain dispatch for %s", a.Name)
			}
			if fault.Outcome != "" {
				a.Attempts = nil
				a.Outcome, a.Inspect = fault.Outcome, fault.Inspect
			}
			if fault.GPU != nil {
				a.GPU = fault.GPU
			}
		}
		if found != len(v.Faults) {
			return report, invalid("unregistered action in variant %s", v.Name)
		}
		hash, err := cpkit.Hash(scenario)
		if err != nil {
			return report, err
		}
		isolated := *r
		isolated.Dir = ""
		result, err := isolated.Run(ctx, scenario)
		if err != nil {
			return report, fmt.Errorf("variant %s: %w", v.Name, err)
		}
		trial := Trial{Name: v.Name, Model: v.Model, Strategy: v.Strategy, ScriptHash: hash, Result: result}
		summary := workeval.Aggregate([]workeval.Scorecard{result.Scorecard})
		if j == 0 {
			base = summary
		} else {
			trial.Regressions = workeval.Compare(base, summary)
			if report.Trials[0].Result.Scorecard.VerifiedBy == "machine" && result.Scorecard.VerifiedBy != "machine" {
				trial.Regressions = append(trial.Regressions, "machine verification lost")
			}
			if result.SimulatedSeconds > report.Trials[0].Result.SimulatedSeconds*1.2 {
				trial.Regressions = append(trial.Regressions, "simulated duration increased by more than 20%")
			}
		}
		report.Passed = report.Passed && result.Passed && result.Scorecard.Pass && len(trial.Regressions) == 0
		report.Trials = append(report.Trials, trial)
	}
	return report, nil
}
