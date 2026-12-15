package sre

import (
	"context"
	"sort"
	"strings"
	"time"

	v1 "k8s.io/api/core/v1"
)

// Replica readiness failure classifications after preflight passed (§6.3).
const (
	ReplicaHealthy        = "healthy"
	ReplicaNoGPU          = "no_gpu_pending"
	ReplicaSlowModelLoad  = "slow_model_load"
	ReplicaNoTraffic      = "no_traffic_routed"
	ReplicaRequestTimeout = "request_timeout"
)

// ReplicaLifecycle tracks the five independent timestamps of one newly added
// serving replica bound to its Pod UID and physical GPU device UUIDs (§6.3):
//
//  1. PreflightAt       — preflight/dispatch timestamp
//  2. ScheduledAt       — Kubernetes PodScheduled condition timestamp
//  3. ModelLoadedAt     — Container Ready / model weights loaded timestamp
//  4. FirstResponseAt   — first successful request served by this Pod
//  5. StableSatisfiedAt — service/replica sustained within SLO
type ReplicaLifecycle struct {
	PodName           string     `json:"pod_name"`
	PodUID            string     `json:"pod_uid"`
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
	AddedExpected    int                `json:"added_expected"`
	AddedObserved    int                `json:"added_observed"`
	LateOrFailedRate float64            `json:"late_or_failed_rate"`
	FailureCounts    map[string]int     `json:"failure_counts,omitempty"`
	Replicas         []ReplicaLifecycle `json:"replicas,omitempty"`
}

// ReplicaPodObservation supplies per-Pod telemetry observed from DCGM and
// serving/ingress metrics when classifying newly added replicas.
type ReplicaPodObservation struct {
	GPUUUIDs        []string
	FirstResponseAt *time.Time
	StableAt        *time.Time
	ServedRequests  float64
	TimedOut        bool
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

	// Select pods created at or after scale-out (or newest pods belonging to deploymentPrefix).
	var candidates []v1.Pod
	for _, p := range pods {
		if p.DeletionTimestamp != nil || p.UID == "" {
			continue
		}
		if deploymentPrefix != "" && !strings.HasPrefix(p.Name, deploymentPrefix+"-") {
			continue
		}
		if !p.CreationTimestamp.Time.IsZero() && p.CreationTimestamp.Time.Before(preflightAt.Add(-5*time.Second)) {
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
		candidates = candidates[:expected]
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
	// Any missing expected replica counts as unscheduled / no_gpu_pending.
	if missing := expected - rep.AddedObserved; missing > 0 {
		lateOrFailed += missing
		rep.FailureCounts[ReplicaNoGPU] += missing
	}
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
		PodName:     pod.Name,
		PodUID:      string(pod.UID),
		NodeName:    pod.Spec.NodeName,
		GPUUUIDs:    append([]string(nil), obs.GPUUUIDs...),
		PreflightAt: preflightAt,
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
				if rl.ModelLoadedAt == nil || t.After(*rl.ModelLoadedAt) {
					rl.ModelLoadedAt = &t
				}
			}
		}
	}
	if obs.FirstResponseAt != nil {
		t := obs.FirstResponseAt.UTC()
		rl.FirstResponseAt = &t
	}
	if obs.StableAt != nil {
		t := obs.StableAt.UTC()
		rl.StableSatisfiedAt = &t
	}

	deadline := preflightAt.Add(readyBudget)
	switch {
	case rl.ScheduledAt == nil && pod.Spec.NodeName == "":
		rl.FailureClass = ReplicaNoGPU
		rl.Reason = firstString(schedMsg, "pod pending scheduler GPU binding")
	case rl.ModelLoadedAt == nil:
		rl.FailureClass = ReplicaSlowModelLoad
		rl.Reason = "container not ready / model weights still loading"
	case obs.TimedOut:
		rl.FailureClass = ReplicaRequestTimeout
		rl.Reason = "routed requests timed out on new replica"
	case rl.FirstResponseAt == nil && obs.ServedRequests <= 0:
		if rl.ModelLoadedAt.After(deadline) {
			rl.FailureClass = ReplicaSlowModelLoad
			rl.Reason = "model load exceeded readiness budget"
		} else {
			rl.FailureClass = ReplicaNoTraffic
			rl.Reason = "pod ready with bound GPU, but zero traffic routed"
		}
	case rl.FirstResponseAt != nil && rl.FirstResponseAt.After(deadline):
		if rl.ModelLoadedAt.After(deadline) {
			rl.FailureClass = ReplicaSlowModelLoad
			rl.Reason = "model load exceeded readiness budget before first response"
		} else {
			rl.FailureClass = ReplicaNoTraffic
			rl.Reason = "first response arrived after readiness budget"
		}
	default:
		if now.After(deadline) && rl.FirstResponseAt == nil && obs.ServedRequests > 0 {
			// Traffic counter moved without explicit FirstResponseAt timestamp:
			// use ModelLoadedAt when within deadline.
			if rl.ModelLoadedAt.After(deadline) {
				rl.FailureClass = ReplicaSlowModelLoad
				rl.Reason = "model load exceeded readiness budget"
				return rl
			}
		}
		rl.OnTime = true
		rl.FailureClass = ReplicaHealthy
	}
	return rl
}

func firstString(xs ...string) string {
	for _, x := range xs {
		if strings.TrimSpace(x) != "" {
			return x
		}
	}
	return ""
}

// collectReplicaRollout queries live namespace Pods and DCGM pod->UUID bindings
// on best-effort read-only basis during servingScale.Inspect.
func (a *servingScale) collectReplicaRollout(ctx context.Context, ns, depName string, receipt scaleReceipt) *ReplicaRolloutReport {
	if receipt.After <= receipt.Before || a.i == nil || a.i.k == nil {
		return nil
	}
	pods, err := inventory[v1.Pod](ctx, a.i.k, "/api/v1/namespaces/"+ns+"/pods", 2000)
	if err != nil {
		return nil
	}
	obs := map[string]ReplicaPodObservation{}
	if a.i.p.c != nil {
		if ss, err := a.i.p.instant(ctx, `DCGM_FI_DEV_GPU_UTIL{namespace="`+ns+`",pod=~"`+depName+`-.*"}`, time.Time{}); err == nil {
			byPod := map[string][]string{}
			for _, s := range ss {
				pod := s.Labels["pod"]
				uuid := s.Labels["UUID"]
				if pod != "" && uuid != "" {
					byPod[pod] = append(byPod[pod], uuid)
				}
			}
			for pod, uuids := range byPod {
				sort.Strings(uuids)
				o := obs[pod]
				o.GPUUUIDs = uuids
				obs[pod] = o
			}
		}
	}
	now := time.Now().UTC()
	rep := EvaluateReplicaRollout(pods, depName, receipt, obs, now, 3*time.Minute)
	return &rep
}
