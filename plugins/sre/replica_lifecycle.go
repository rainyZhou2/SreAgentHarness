package sre

import (
	"sort"
	"strings"
	"time"

	v1 "k8s.io/api/core/v1"

	"go-sre-harness/internal/quota"
)

// Replica readiness failure classifications after preflight passed (§6.3).
const (
	ReplicaHealthy        = "healthy"
	ReplicaUnknown        = "insufficient_evidence"
	ReplicaLateTraffic    = "late_first_traffic"
	ReplicaNoGPU          = "no_gpu_pending"
	ReplicaSlowModelLoad  = "slow_model_load"
	ReplicaNoTraffic      = "no_traffic_routed"
	ReplicaRequestTimeout = "request_timeout"
)

type ReplicaLifecycle struct {
	PodName           string     `json:"pod_name"`
	PodUID            string     `json:"pod_uid"`
	ContainerID       string     `json:"container_id,omitempty"`
	ContainerReadyAt  *time.Time `json:"container_ready_at,omitempty"`
	ModelProbedAt     *time.Time `json:"model_probed_at,omitempty"`
	FirstKVHandoffAt  *time.Time `json:"first_kv_handoff_at,omitempty"`
	TrafficFrom       *time.Time `json:"traffic_from,omitempty"`
	TrafficThrough    *time.Time `json:"traffic_through,omitempty"`
	RoutedRequests    *float64   `json:"routed_requests,omitempty"`
	ServedRequests    *float64   `json:"served_requests,omitempty"`
	TimedOut          *bool      `json:"timed_out,omitempty"`
	NodeName          string     `json:"node_name,omitempty"`
	GPUUUIDs          []string   `json:"gpu_uuids,omitempty"`
	PreflightAt       time.Time  `json:"preflight_at"`
	ScheduledAt       *time.Time `json:"scheduled_at,omitempty"`
	ModelLoadedAt     *time.Time `json:"model_loaded_at,omitempty"`
	FirstResponseAt   *time.Time `json:"first_response_at,omitempty"`
	StableSatisfiedAt *time.Time `json:"stable_satisfied_at,omitempty"`
	OnTime            bool       `json:"on_time"`
	FailureClass      string     `json:"failure_class"`
	Reason            string     `json:"reason,omitempty"`
}

// ReplicaRolloutReport summarizes all newly added replicas of one scale-out
// action and reports the share that failed to become serviceable on time (§6.3).
type ReplicaRolloutReport struct {
	bindings         []quota.Binding
	ObservedAt       time.Time          `json:"observed_at"`
	Unknown          int                `json:"unknown,omitempty"`
	AddedExpected    int                `json:"added_expected"`
	AddedObserved    int                `json:"added_observed"`
	LateOrFailedRate float64            `json:"late_or_failed_rate"`
	FailureCounts    map[string]int     `json:"failure_counts,omitempty"`
	Replicas         []ReplicaLifecycle `json:"replicas,omitempty"`
}

// ReplicaPodObservation supplies per-Pod telemetry observed from DCGM and
// serving/ingress metrics when classifying newly added replicas.
type ReplicaPodObservation struct {
	GPUUUIDs         []string
	ContainerID      string
	Prefill          bool
	ModelLoadedAt    *time.Time
	ModelProbedAt    *time.Time
	FirstKVHandoffAt *time.Time
	TrafficFrom      *time.Time
	TrafficThrough   *time.Time
	RoutedRequests   float64
	FirstResponseAt  *time.Time
	StableAt         *time.Time
	ServedRequests   float64
	TimedOut         bool
}

// EvaluateReplicaRollout correlates Kubernetes Pod conditions with GPU device
// bindings and serving traffic to classify each newly added replica (§6.3).
//
// readyBudget is the expected maximum duration from PreflightAt to first
// successful traffic response (default 3m when <= 0).
func EvaluateReplicaRollout(
	pods []v1.Pod,
	deploymentPrefix string,
	receipt scaleReceipt,
	obsByPod map[string]ReplicaPodObservation,
	now time.Time,
	readyBudget time.Duration,
) ReplicaRolloutReport {
	expected := max(0, receipt.After-receipt.Before)
	rep := ReplicaRolloutReport{
		AddedExpected: expected,
		ObservedAt:    now.UTC(),
		FailureCounts: map[string]int{},
	}
	if expected == 0 {
		return rep
	}
	if readyBudget <= 0 {
		readyBudget = 3 * time.Minute
	}
	preflightAt := time.Unix(receipt.IssuedAt, 0).UTC()
	if receipt.IssuedAt <= 0 {
		preflightAt = now.UTC()
	}

	var candidates []v1.Pod
	for _, p := range pods {
		if p.DeletionTimestamp != nil || p.UID == "" {
			continue
		}
		if deploymentPrefix != "" && !strings.HasPrefix(p.Name, deploymentPrefix+"-") {
			continue
		}
		if p.CreationTimestamp.Time.Before(preflightAt) || p.CreationTimestamp.Time.After(now) {
			continue
		}
		candidates = append(candidates, p)
	}
	sort.Slice(candidates, func(i, j int) bool {
		if !candidates[i].CreationTimestamp.Time.Equal(candidates[j].CreationTimestamp.Time) {
			return candidates[i].CreationTimestamp.Time.After(candidates[j].CreationTimestamp.Time)
		}
		return candidates[i].Name < candidates[j].Name
	})
	if len(candidates) > expected {
		candidates = nil
	}

	lateOrFailed := 0
	for _, pod := range candidates {
		rl := classifyPodLifecycle(pod, preflightAt, obsByPod[pod.Name], now, readyBudget)
		rep.Replicas = append(rep.Replicas, rl)
		if !rl.OnTime {
			lateOrFailed++
			rep.FailureCounts[rl.FailureClass]++
		}
	}
	rep.AddedObserved = len(rep.Replicas)
	if missing := expected - rep.AddedObserved; missing > 0 {
		lateOrFailed += missing
		rep.FailureCounts[ReplicaUnknown] += missing
	}
	rep.Unknown = rep.FailureCounts[ReplicaUnknown]
	rep.LateOrFailedRate = float64(lateOrFailed) / float64(expected)
	if len(rep.FailureCounts) == 0 {
		rep.FailureCounts = nil
	}
	return rep
}

func classifyPodLifecycle(
	pod v1.Pod,
	preflightAt time.Time,
	obs ReplicaPodObservation,
	now time.Time,
	readyBudget time.Duration,
) ReplicaLifecycle {
	rl := ReplicaLifecycle{
		PodName:           pod.Name,
		PodUID:            string(pod.UID),
		NodeName:          pod.Spec.NodeName,
		GPUUUIDs:          append([]string(nil), obs.GPUUUIDs...),
		PreflightAt:       preflightAt,
		ContainerID:       obs.ContainerID,
		ModelLoadedAt:     obs.ModelLoadedAt,
		ModelProbedAt:     obs.ModelProbedAt,
		FirstResponseAt:   obs.FirstResponseAt,
		FirstKVHandoffAt:  obs.FirstKVHandoffAt,
		StableSatisfiedAt: obs.StableAt,
		TrafficFrom:       obs.TrafficFrom,
		TrafficThrough:    obs.TrafficThrough,
		FailureClass:      ReplicaUnknown,
	}
	if obs.TrafficFrom != nil && obs.TrafficThrough != nil && validSampleCount(obs.RoutedRequests) && validSampleCount(obs.ServedRequests) && obs.ServedRequests <= obs.RoutedRequests {
		rl.RoutedRequests, rl.ServedRequests, rl.TimedOut = &obs.RoutedRequests, &obs.ServedRequests, &obs.TimedOut
	}
	var schedMsg string
	for _, cond := range pod.Status.Conditions {
		switch cond.Type {
		case v1.PodScheduled:
			if cond.Status == v1.ConditionTrue && !cond.LastTransitionTime.Time.IsZero() {
				t := cond.LastTransitionTime.Time.UTC()
				rl.ScheduledAt = &t
			} else if cond.Status == v1.ConditionFalse {
				schedMsg = cond.Message
			}
		case v1.ContainersReady, v1.PodReady:
			if cond.Status == v1.ConditionTrue && !cond.LastTransitionTime.Time.IsZero() {
				t := cond.LastTransitionTime.Time.UTC()
				if rl.ContainerReadyAt == nil || t.After(*rl.ContainerReadyAt) {
					rl.ContainerReadyAt = &t
				}
			}
		}
	}
	first := rl.FirstResponseAt
	if obs.Prefill {
		first = rl.FirstKVHandoffAt
	}
	deadline := preflightAt.Add(readyBudget)
	switch {
	case rl.ScheduledAt == nil && pod.Spec.NodeName == "" && (strings.Contains(schedMsg, "Insufficient nvidia.com/gpu") || strings.Contains(schedMsg, "Insufficient nvidia.com/mig-")):
		rl.FailureClass, rl.Reason = ReplicaNoGPU, "scheduler reported insufficient GPU resources"
	case rl.ScheduledAt == nil || pod.Spec.NodeName == "" || rl.ScheduledAt.Before(preflightAt) || rl.ScheduledAt.After(now):
		rl.Reason = "missing or inconsistent scheduling evidence"
	case rl.ModelLoadedAt == nil || rl.ModelLoadedAt.Before(*rl.ScheduledAt) || rl.ModelLoadedAt.After(now):
		rl.Reason = "model load evidence unavailable"
	case rl.ModelLoadedAt.After(deadline):
		rl.FailureClass, rl.Reason = ReplicaSlowModelLoad, "model load exceeded readiness budget"
	case rl.ContainerReadyAt == nil || rl.ContainerReadyAt.After(now) || rl.ModelProbedAt == nil || rl.ModelProbedAt.Before(*rl.ModelLoadedAt) || rl.ModelProbedAt.After(now) || len(rl.GPUUUIDs) == 0:
		rl.Reason = "missing readiness, model probe or device binding"
	case obs.TimedOut:
		rl.FailureClass, rl.Reason = ReplicaRequestTimeout, "routed requests timed out on new replica"
	case rl.RoutedRequests == nil || obs.TrafficFrom.After(*rl.ModelLoadedAt) || obs.TrafficThrough.Before(*rl.ModelProbedAt) || obs.TrafficThrough.After(now):
		rl.Reason = "traffic coverage missing or inconsistent"
	case first == nil && obs.RoutedRequests == 0 && !obs.TrafficThrough.Before(deadline) && !rl.ModelProbedAt.After(deadline) && !rl.ContainerReadyAt.After(deadline):
		rl.FailureClass, rl.Reason = ReplicaNoTraffic, "no requests routed during the readiness window"
	case first == nil || first.Before(*rl.ModelProbedAt) || first.Before(*rl.ContainerReadyAt) || first.After(*obs.TrafficThrough) || obs.ServedRequests == 0:
		rl.Reason = "first successful traffic not verified"
	case first.After(deadline):
		rl.FailureClass, rl.Reason = ReplicaLateTraffic, "first successful traffic after readiness budget"
	case obs.StableAt == nil || obs.StableAt.Before(*first) || obs.StableAt.After(*obs.TrafficThrough):
		rl.Reason = "sustained service not verified"
	default:
		rl.OnTime, rl.FailureClass = true, ReplicaHealthy
	}
	return rl
}
