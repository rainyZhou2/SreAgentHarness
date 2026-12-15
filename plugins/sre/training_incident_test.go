package sre

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/work"
)

type staticStateReader struct {
	since time.Time
	facts map[string]string
}

func (s staticStateReader) CurrentFact(_ context.Context, _, subject, predicate string, at time.Time) (outcome.FactValue, bool, error) {
	if v, ok := s.facts[subject+"|"+predicate]; ok {
		return outcome.FactValue{Value: v, ObservedAt: at, ValidFrom: s.since}, true, nil
	}
	return outcome.FactValue{}, false, nil
}

func TestTrainingRecoveryRejectsInferenceLatencyGoalsAndRequiresCheckpointAndStepRate(t *testing.T) {
	job := TrainingJobSLO{
		Ref:         "trainingjob://ml/pretrain-70b",
		Selector:    `namespace="ml",job="pretrain-70b"`,
		MinStepRate: 1.5,
	}
	validSpec := TrainingSuccess(job)
	validGoal := work.GoalSpec{
		Intent:      "restore distributed training progress",
		SubjectRefs: []string{job.Ref},
		Success:     &validSpec,
	}
	if err := ValidateTrainingGoal(validGoal); err != nil {
		t.Fatalf("expected TrainingSuccess to pass ValidateTrainingGoal, got %v", err)
	}

	// 1. Reject inference latency metrics (TTFT / TPOT / source=inference) on training-recovery.
	ttftSpec := TTFTSuccess("deployment://prod/vllm", 0.8)
	badInferenceGoal := work.GoalSpec{
		Intent:      "wrongly use inference TTFT SLO for training job",
		SubjectRefs: []string{job.Ref},
		Success:     &ttftSpec,
	}
	err := ValidateTrainingGoal(badInferenceGoal)
	if !errors.Is(err, work.ErrInvalid) || !strings.Contains(err.Error(), "forbids metric") {
		t.Fatalf("expected inference TTFT goal to be rejected on training-recovery, got %v", err)
	}

	// 2. Reject missing checkpoint_consistent objective even if step_progression is present.
	partialSpec := validSpec
	partialSpec.AllOf = []outcome.Objective{validSpec.AllOf[0], validSpec.AllOf[1], validSpec.AllOf[3]}
	missingCheckpointGoal := work.GoalSpec{
		Intent:      "recover step rate without checkpoint verification",
		SubjectRefs: []string{job.Ref},
		Success:     &partialSpec,
	}
	err = ValidateTrainingGoal(missingCheckpointGoal)
	if !errors.Is(err, work.ErrInvalid) || !strings.Contains(err.Error(), "checkpoint_consistent") {
		t.Fatalf("expected missing checkpoint_consistent objective to be rejected, got %v", err)
	}
}

func TestTrainingRecoveryCapabilityAndOutcomeVerification(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	checkpointVal := "0" // initially inconsistent across ranks
	stepRateVal := "0"   // initially hung (NCCL stall)

	transport := kubeRoundTrip(func(r *http.Request) (*http.Response, error) {
		mu.Lock()
		cpV := checkpointVal
		srV := stepRateVal
		mu.Unlock()

		switch r.URL.Path {
		case "/api/v1/query_range":
			q := r.URL.Query().Get("query")
			startSec, _ := strconv.ParseInt(r.URL.Query().Get("start"), 10, 64)
			endSec, _ := strconv.ParseInt(r.URL.Query().Get("end"), 10, 64)
			stepSec, _ := strconv.ParseInt(r.URL.Query().Get("step"), 10, 64)
			if stepSec <= 0 {
				stepSec = 60
			}
			val := "0"
			switch {
			case strings.Contains(q, "training_checkpoint_consistent"):
				val = cpV
			case strings.Contains(q, "training_global_step_total"):
				val = srV
			}
			var samples [][]any
			for ts := startSec; ts <= endSec; ts += stepSec {
				samples = append(samples, []any{float64(ts), val})
			}
			if len(samples) == 0 || int64(samples[len(samples)-1][0].(float64)) < endSec {
				samples = append(samples, []any{float64(endSec), val})
			}
			body, _ := json.Marshal(map[string]any{
				"status": "success",
				"data": map[string]any{
					"resultType": "matrix",
					"result": []map[string]any{
						{"metric": map[string]string{"job": "pretrain-70b"}, "values": samples},
					},
				},
			})
			return kubeResponse(http.StatusOK, string(body))
		default:
			return kubeResponse(http.StatusNotFound, `{"message":"not found"}`)
		}
	})

	httpClient := &http.Client{Transport: transport}
	jobCfg := TrainingJobSLO{
		Ref:          "trainingjob://ml/pretrain-70b",
		Selector:     `namespace="ml",job="pretrain-70b"`,
		MinStepRate:  1.2,
		StableWindow: cpkit.Duration(5 * time.Minute),
	}
	set, err := Build(Config{
		Tenant: "acme",
		Kubernetes: &KubernetesConfig{
			HTTPConfig: capability.HTTPConfig{URL: "https://k8s.local", HTTP: httpClient},
			Namespaces: []string{"ml"},
		},
		AIInfra: &AIInfraConfig{
			Prometheus: capability.HTTPConfig{URL: "https://prom.local", HTTP: httpClient},
			Training: &TrainingConfig{
				Jobs: []TrainingJobSLO{jobCfg},
			},
		},
	}, capability.Options{})
	if err != nil {
		t.Fatal(err)
	}

	foundTpl := false
	for _, tpl := range set.WorkTemplates() {
		if tpl.ID == TrainingRecoveryTemplateID {
			foundTpl = true
		}
	}
	if !foundTpl {
		t.Fatal("expected training-recovery template in capability.Set")
	}
	if len(set.EventGoals()) != 1 || set.EventGoals()[0].Key.TemplateID != TrainingRecoveryTemplateID {
		t.Fatalf("expected training-recovery EventGoal registered, got %+v", set.EventGoals())
	}

	states := staticStateReader{
		since: now,
		facts: map[string]string{
			jobCfg.Ref + "|phase":           "Running",
			jobCfg.Ref + "|failed_replicas": "0",
		},
	}
	ev := &outcome.Evaluator{
		Metrics: outcome.MetricSourceMap(set.MetricSources()),
		States:  states,
	}
	spec := set.EventGoals()[0].Success
	if err := spec.Normalize(); err != nil {
		t.Fatal(err)
	}

	// While rank pods are Running, hung step progression / inconsistent checkpoint MUST NOT satisfy recovery.
	evalHung := ev.Evaluate(context.Background(), spec, outcome.Input{
		TenantID: "acme",
		WorkID:   "w-train-1",
		Now:      now,
	})
	if evalHung.Verdict == outcome.Satisfied {
		t.Fatalf("hung training job with Running pods must not evaluate to SATISFIED: %+v", evalHung)
	}

	// Once checkpoint is consistent (1) and step progression rate >= 1.2 steps/s,
	// recovery enters stabilization and reaches SATISFIED after StableFor (5m).
	mu.Lock()
	checkpointVal = "1"
	stepRateVal = "1.8"
	mu.Unlock()

	prev := evalHung
	for minute := 1; minute <= 6; minute++ {
		prev = ev.Evaluate(context.Background(), spec, outcome.Input{
			TenantID: "acme",
			WorkID:   "w-train-1",
			Now:      now.Add(time.Duration(minute) * time.Minute),
			Previous: &prev,
		})
	}
	evalRecovered := prev
	if evalRecovered.Verdict != outcome.Satisfied {
		t.Fatalf("expected SATISFIED once checkpoint consistency and step rate hold for StableFor, got %s: %+v", evalRecovered.Verdict, evalRecovered.Reasons)
	}
}
