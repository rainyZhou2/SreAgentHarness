package sre

import (
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func TestEvaluateReplicaRolloutTracksFiveTimestampsAndFailureClasses(t *testing.T) {
	t0 := time.Date(2026, 12, 13, 14, 0, 0, 0, time.UTC)
	receipt := scaleReceipt{
		IssuedAt:  t0.Unix(),
		EffectKey: "action:acme:001",
		UID:       "dep-1",
		Before:    2,
		After:     6, // 4 new replicas expected
	}

	mkPod := func(name, uid, node string, createdOffset time.Duration, conds ...v1.PodCondition) v1.Pod {
		return v1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              name,
				UID:               types.UID(uid),
				CreationTimestamp: metav1.NewTime(t0.Add(createdOffset)),
			},
			Spec:   v1.PodSpec{NodeName: node},
			Status: v1.PodStatus{Conditions: conds},
		}
	}

	// Pod 1: Healthy on-time (scheduled +5s, model loaded +45s, first response +50s, stable +2m).
	p1Sched := t0.Add(5 * time.Second)
	p1Ready := t0.Add(45 * time.Second)
	p1First := t0.Add(50 * time.Second)
	p1Stable := t0.Add(2 * time.Minute)
	pod1 := mkPod("pool-rs-1", "pod-uid-1", "gpu-node-a", 2*time.Second,
		v1.PodCondition{Type: v1.PodScheduled, Status: v1.ConditionTrue, LastTransitionTime: metav1.NewTime(p1Sched)},
		v1.PodCondition{Type: v1.PodReady, Status: v1.ConditionTrue, LastTransitionTime: metav1.NewTime(p1Ready)},
	)

	// Pod 2: Pending GPU binding (no_gpu_pending).
	pod2 := mkPod("pool-rs-2", "pod-uid-2", "", 2*time.Second,
		v1.PodCondition{Type: v1.PodScheduled, Status: v1.ConditionFalse, Message: "0/8 nodes are available: Insufficient nvidia.com/gpu"},
	)

	// Pod 3: Scheduled, but model weights still loading (slow_model_load).
	pod3 := mkPod("pool-rs-3", "pod-uid-3", "gpu-node-b", 3*time.Second,
		v1.PodCondition{Type: v1.PodScheduled, Status: v1.ConditionTrue, LastTransitionTime: metav1.NewTime(t0.Add(6 * time.Second))},
		v1.PodCondition{Type: v1.PodReady, Status: v1.ConditionFalse},
	)

	// Pod 4: Ready on time with bound GPU UUID, but zero traffic routed (no_traffic_routed).
	pod4 := mkPod("pool-rs-4", "pod-uid-4", "gpu-node-c", 4*time.Second,
		v1.PodCondition{Type: v1.PodScheduled, Status: v1.ConditionTrue, LastTransitionTime: metav1.NewTime(t0.Add(6 * time.Second))},
		v1.PodCondition{Type: v1.PodReady, Status: v1.ConditionTrue, LastTransitionTime: metav1.NewTime(t0.Add(40 * time.Second))},
	)

	lateLoad := t0.Add(190 * time.Second)
	through := t0.Add(4 * time.Minute)
	obs := map[string]ReplicaPodObservation{
		"pool-rs-3": {ModelLoadedAt: &lateLoad},
		"pool-rs-1": {
			ModelLoadedAt: &p1Ready, ModelProbedAt: &p1Ready, TrafficFrom: &p1Sched, TrafficThrough: &through, RoutedRequests: 420,
			GPUUUIDs:        []string{"GPU-1111aaaa"},
			FirstResponseAt: &p1First,
			StableAt:        &p1Stable,
			ServedRequests:  420,
		},
		"pool-rs-4": {
			ModelLoadedAt: &p1Ready, ModelProbedAt: &p1Ready, TrafficFrom: &p1Sched, TrafficThrough: &through,
			GPUUUIDs:       []string{"GPU-4444dddd"},
			ServedRequests: 0,
		},
	}

	rep := EvaluateReplicaRollout([]v1.Pod{pod1, pod2, pod3, pod4}, "pool", receipt, obs, t0.Add(4*time.Minute), 3*time.Minute)
	if rep.AddedExpected != 4 || rep.AddedObserved != 4 {
		t.Fatalf("expected 4/4 observed new replicas, got %+v", rep)
	}
	// 3 out of 4 failed to serve on time -> LateOrFailedRate = 0.75.
	if rep.LateOrFailedRate != 0.75 {
		t.Fatalf("expected LateOrFailedRate=0.75, got %v (%+v)", rep.LateOrFailedRate, rep.FailureCounts)
	}
	if rep.FailureCounts[ReplicaNoGPU] != 1 || rep.FailureCounts[ReplicaSlowModelLoad] != 1 || rep.FailureCounts[ReplicaNoTraffic] != 1 {
		t.Fatalf("unexpected failure breakdown: %+v", rep.FailureCounts)
	}

	byPod := map[string]ReplicaLifecycle{}
	for _, r := range rep.Replicas {
		byPod[r.PodName] = r
	}
	r1 := byPod["pool-rs-1"]
	if !r1.OnTime || r1.FailureClass != ReplicaHealthy || r1.PodUID != "pod-uid-1" ||
		len(r1.GPUUUIDs) != 1 || r1.GPUUUIDs[0] != "GPU-1111aaaa" ||
		r1.ScheduledAt == nil || r1.ModelLoadedAt == nil || r1.FirstResponseAt == nil || r1.StableSatisfiedAt == nil {
		t.Fatalf("pod1 5-milestone lifecycle incomplete: %+v", r1)
	}

	// Verify request_timeout classification when routed requests time out on new replica.
	obs["pool-rs-4"] = ReplicaPodObservation{
		ModelLoadedAt: &p1Ready, ModelProbedAt: &p1Ready,
		GPUUUIDs:        []string{"GPU-4444dddd"},
		FirstResponseAt: &p1First,
		TimedOut:        true,
	}
	repTimeout := EvaluateReplicaRollout([]v1.Pod{pod4}, "pool", scaleReceipt{IssuedAt: t0.Unix(), Before: 2, After: 3}, obs, t0.Add(2*time.Minute), 3*time.Minute)
	if repTimeout.FailureCounts[ReplicaRequestTimeout] != 1 {
		t.Fatalf("expected request_timeout classification, got %+v", repTimeout)
	}
}

func TestEvaluateReplicaRolloutMissingEvidence(t *testing.T) {
	now := time.Unix(1800000000, 0).UTC()
	start := now.Add(-4 * time.Minute)
	r := scaleReceipt{IssuedAt: start.Unix(), Before: 1, After: 2}
	pod := v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pool-rep", UID: "u", CreationTimestamp: metav1.NewTime(start.Add(time.Second))}}
	check := func(pods []v1.Pod, obs ReplicaPodObservation) {
		t.Helper()
		report := EvaluateReplicaRollout(pods, "pool", r, map[string]ReplicaPodObservation{"pool-rep": obs}, now, 0)
		if report.FailureCounts["insufficient_evidence"] != 1 {
			t.Errorf("unexpected classification %+v", report)
		}
	}
	check(nil, ReplicaPodObservation{})
	pod.Status.Conditions = []v1.PodCondition{{Type: v1.PodScheduled, Status: v1.ConditionFalse, Message: "Insufficient memory"}}
	check([]v1.Pod{pod}, ReplicaPodObservation{})
	pod.Spec.NodeName = "node"
	pod.Status.Conditions = []v1.PodCondition{
		{Type: v1.PodScheduled, Status: v1.ConditionTrue, LastTransitionTime: metav1.NewTime(start.Add(2 * time.Second))},
		{Type: v1.PodReady, Status: v1.ConditionTrue, LastTransitionTime: metav1.NewTime(start.Add(5 * time.Second))},
	}
	check([]v1.Pod{pod}, ReplicaPodObservation{})
	check([]v1.Pod{pod}, ReplicaPodObservation{ServedRequests: 5})
}
