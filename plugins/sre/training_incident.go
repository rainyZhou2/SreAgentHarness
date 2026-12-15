package sre

import (
	"context"
	"fmt"
	"strings"
	"time"

	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/work"
)

// TrainingRecoveryTemplateID is the dedicated distributed training recovery template (§5.3).
const TrainingRecoveryTemplateID = "training-recovery"

// TrainingJobSLO configures machine-verifiable recovery criteria for a
// distributed training job (checkpoint consistency + step progression rate).
type TrainingJobSLO struct {
	Ref              string         `json:"ref"`
	Selector         string         `json:"selector"`
	MinStepRate      float64        `json:"min_step_rate_per_s"`
	StableWindow     cpkit.Duration `json:"stable_window,omitempty"`     // default 5m
	StepMetric       string         `json:"step_metric,omitempty"`       // default training_global_step_total
	CheckpointMetric string         `json:"checkpoint_metric,omitempty"` // default training_checkpoint_consistent
}

var trainingQueries = []string{"checkpoint_consistent", "step_progression_rate"}

func newTraining(cfg TrainingConfig, k *kube, p promAPI, group string) (*training, error) {
	tr := &training{
		cfg:      cfg,
		k:        k,
		p:        p,
		group:    group,
		byRef:    map[string]TrainingJobSLO{},
		progress: map[string]progress{},
	}
	for _, raw := range cfg.Jobs {
		j := raw
		ref, err := cpkit.NormalizeRef(j.Ref)
		if err != nil {
			return nil, fmt.Errorf("ai_infra: training job ref %q: %w", j.Ref, err)
		}
		if cpkit.RefScheme(ref) != "trainingjob" {
			return nil, fmt.Errorf("ai_infra: training job %s must use trainingjob://<namespace>/<name>", ref)
		}
		if _, _, err := k.nsName(ref, "trainingjob"); err != nil {
			return nil, fmt.Errorf("ai_infra: training job %s: %w", ref, err)
		}
		if !selectorRe.MatchString(j.Selector) {
			return nil, fmt.Errorf("ai_infra: training job %s: selector must be label matchers like namespace=\"ml\",job=\"pretrain\"", ref)
		}
		if j.MinStepRate <= 0 {
			return nil, fmt.Errorf("ai_infra: training job %s: min_step_rate_per_s must be > 0", ref)
		}
		if _, dup := tr.byRef[ref]; dup {
			return nil, fmt.Errorf("ai_infra: training job %s configured twice", ref)
		}
		j.Ref = ref
		tr.byRef[ref] = j
		tr.order = append(tr.order, ref)
	}
	return tr, nil
}

func (j TrainingJobSLO) expr(query string) (string, error) {
	sel := "{" + j.Selector + "}"
	switch query {
	case "checkpoint_consistent":
		metric := strings.TrimSpace(j.CheckpointMetric)
		if metric == "" {
			metric = "training_checkpoint_consistent"
		}
		return fmt.Sprintf("min(%s%s)", metric, sel), nil
	case "step_progression_rate":
		metric := strings.TrimSpace(j.StepMetric)
		if metric == "" {
			metric = "training_global_step_total"
		}
		return fmt.Sprintf("min(rate(%s%s[5m]))", metric, sel), nil
	default:
		return "", fmt.Errorf("unknown training query %q (supported: %s)", query, strings.Join(trainingQueries, ", "))
	}
}

func (t *training) RegisterOutcomes(r capability.OutcomeRegistry) error {
	return r.AddMetricSource("training", t)
}

func (t *training) QueryRange(ctx context.Context, q outcome.MetricQuery) (outcome.MetricResult, error) {
	ref, err := cpkit.NormalizeRef(q.TargetRef)
	if err != nil {
		return outcome.MetricResult{}, fmt.Errorf("training: invalid target %q: %w", q.TargetRef, err)
	}
	j, ok := t.byRef[ref]
	if !ok {
		return outcome.MetricResult{}, fmt.Errorf("training: %s is not a configured training job SLO", ref)
	}
	expr, err := j.expr(q.Query)
	if err != nil {
		return outcome.MetricResult{}, err
	}
	return t.p.rangeQuery(ctx, expr, q)
}

// WorkTemplates contributes the dedicated distributed training recovery template.
func (t *training) WorkTemplates() []work.Template {
	return []work.Template{TrainingRecoveryTemplate()}
}

// EventGoals binds machine-verifiable checkpoint consistency + step progression
// goals onto distributed training recovery Works.
func (t *training) EventGoals() []work.EventGoal {
	goals := make([]work.EventGoal, 0, len(t.order))
	for _, ref := range t.order {
		spec := TrainingSuccess(t.byRef[ref])
		goals = append(goals, work.EventGoal{
			Key:     work.EventGoalKey{TemplateID: TrainingRecoveryTemplateID, Subject: ref},
			Success: spec,
			StageID: "mitigate",
		})
	}
	return goals
}

// TrainingRecoveryTemplate defines the lifecycle and strict SLO guardrails for
// distributed training incidents (§5.3):
//   - Requires machine verification of BOTH checkpoint_consistent and step_progression.
//   - Explicitly forbids inference latency metrics (ttft*, tpot*, e2e_p95, stream_break*,
//     or source "inference") so training tasks can never close on serving latency objectives.
func TrainingRecoveryTemplate() work.Template {
	return work.Template{
		ID:                    TrainingRecoveryTemplateID,
		Version:               1,
		Kind:                  work.KindAIInfra,
		Queue:                 work.QueueIncident,
		RequireMachineSuccess: true,
		RequiredObjectiveIDs:  []string{"checkpoint_consistent", "step_progression"},
		ForbiddenMetricQueries: []string{
			"inference",
			"ttft",
			"tpot",
			"e2e_p95",
			"stream_break",
		},
		Stages: []work.Stage{
			{
				ID:    "investigate",
				Type:  work.StageRun,
				Phase: "investigate",
				Run: &work.RunSpec{
					Goal: "Distributed training job ${subjects} stalled or failed (\"${title}\"). ${goal.description}\n" +
						"Use read-only training.status, gpu.status (ECC/Xid/NVLink/temperature) and node/pod events to separate " +
						"collective communication hangs (NCCL timeout), hardware GPU faults, storage/checkpoint corruption and " +
						"preemption. Verify the latest consistent checkpoint across ranks before proposing node.cordon or " +
						"training.suspend/resume. Never use inference latency metrics (TTFT/TPOT) to judge training health, and " +
						"do not perform production writes directly.",
				},
			},
			{
				ID:        "mitigate",
				Type:      work.StageAction,
				Phase:     "mitigate",
				OnFailure: "investigate",
				Action: &work.ActionSpec{
					FromProposal: "investigate",
					Allowed:      []string{"training.suspend", "node.cordon", "pod.restart"},
				},
			},
			{
				ID:        "verify",
				Type:      work.StageVerify,
				Phase:     "verify",
				OnFailure: "investigate",
				OnTimeout: work.OnFailBlock,
				Verify: &work.VerifySpec{
					RecheckEvery: cpkit.Duration(time.Minute),
					Timeout:      cpkit.Duration(45 * time.Minute),
				},
			},
			{
				ID:        "review",
				Type:      work.StageRun,
				Phase:     "review",
				OnFailure: work.OnFailSkip,
				Run: &work.RunSpec{
					Goal: "Draft a distributed training recovery postmortem for ${subjects}: lost GPU-hours, root cause " +
						"(hardware Xid, collective communication hang, storage I/O or checkpoint issue), resumed checkpoint " +
						"step, and node quarantine follow-ups.\nInvestigation: ${stage.investigate.summary}",
				},
			},
		},
	}
}

// TrainingSuccess builds the machine-verifiable distributed training recovery
// objective requiring Running phase, zero failed replicas, checkpoint consistency
// across ranks, and sustained step progression rate (§5.3).
func TrainingSuccess(j TrainingJobSLO) outcome.Spec {
	stable := j.StableWindow
	if stable <= 0 {
		stable = cpkit.Duration(5 * time.Minute)
	}
	fresh := cpkit.Duration(2 * time.Minute)
	return outcome.Spec{
		StableFor: stable,
		AllOf: []outcome.Objective{
			{
				ID:        "job_running",
				Kind:      outcome.KindState,
				TargetRef: j.Ref,
				Freshness: fresh,
				State:     &outcome.StateExpr{Predicate: "phase", Equals: "Running"},
			},
			{
				ID:        "zero_failed_replicas",
				Kind:      outcome.KindState,
				TargetRef: j.Ref,
				Freshness: fresh,
				State:     &outcome.StateExpr{Predicate: "failed_replicas", Equals: "0"},
			},
			{
				ID:         "checkpoint_consistent",
				Kind:       outcome.KindMetric,
				TargetRef:  j.Ref,
				Window:     stable,
				MinSamples: 3,
				Freshness:  fresh,
				Metric: &outcome.MetricExpr{
					Source:    "training",
					Query:     "checkpoint_consistent",
					Aggregate: outcome.AggMin,
					Operator:  outcome.OpGTE,
					Threshold: 1,
				},
			},
			{
				ID:         "step_progression",
				Kind:       outcome.KindMetric,
				TargetRef:  j.Ref,
				Window:     stable,
				MinSamples: 3,
				Freshness:  fresh,
				Metric: &outcome.MetricExpr{
					Source:    "training",
					Query:     "step_progression_rate",
					Aggregate: outcome.AggMin,
					Operator:  outcome.OpGTE,
					Threshold: j.MinStepRate,
				},
			},
		},
	}
}

// ValidateTrainingGoal validates a GoalSpec against TrainingRecoveryTemplate's
// machine verification and anti-inference-SLO guardrails.
func ValidateTrainingGoal(goal work.GoalSpec) error {
	if err := goal.Normalize(); err != nil {
		return err
	}
	tpl := TrainingRecoveryTemplate()
	if err := tpl.Normalize(); err != nil {
		return err
	}
	return tpl.ValidateGoal(goal)
}
