package placement

import (
	"errors"
	"testing"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"

	"go-sre-harness/internal/quota"
)

func worker(id, gpu, units string) v1.Node {
	var n v1.Node
	n.Name = id
	n.UID = types.UID(id)
	n.Labels = map[string]string{"gpu": "a100"}
	n.Status.Conditions = []v1.NodeCondition{{Type: v1.NodeReady, Status: v1.ConditionTrue}}
	n.Status.Allocatable = v1.ResourceList{v1.ResourceName(gpu): resource.MustParse(units), v1.ResourceCPU: resource.MustParse("8"), v1.ResourcePods: resource.MustParse("32")}
	return n
}

func workload(name, units string) v1.PodSpec {
	return v1.PodSpec{Containers: []v1.Container{{Resources: v1.ResourceRequirements{Limits: v1.ResourceList{v1.ResourceName(name): resource.MustParse(units)}, Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("2")}}}}}
}

func TestFragmentedCapacity(t *testing.T) {
	spec := workload("nvidia.com/gpu", "8")
	nodes := []v1.Node{worker("a", "nvidia.com/gpu", "4"), worker("b", "nvidia.com/gpu", "4")}
	if _, err := Fit(spec, nodes, nil, 8, 1); !errors.Is(err, quota.ErrExhausted) {
		t.Fatalf("two 4 GPU nodes admitted one 8 GPU replica: %v", err)
	}
	nodes[1] = worker("b", "nvidia.com/gpu", "8")
	got, err := Fit(spec, nodes, nil, 8, 1)
	if err != nil || got.Available != 8 || len(got.Nodes) != 1 {
		t.Fatalf("%+v %v", got, err)
	}
}

func TestMIGPlacement(t *testing.T) {
	const profile = "nvidia.com/mig-1g.10gb"
	spec := workload(profile, "2")
	spec.NodeSelector = map[string]string{"gpu": "a100"}
	a, b, c := worker("a", profile, "8"), worker("b", profile, "8"), worker("c", "nvidia.com/gpu", "8")
	a.Spec.Taints = []v1.Taint{{Key: "dedicated", Effect: v1.TaintEffectNoSchedule}}
	used := v1.Pod{Spec: workload(profile, "5")}
	used.Spec.NodeName = "b"
	fit := func() (Capacity, error) { return Fit(spec, []v1.Node{a, b, c}, []v1.Pod{used}, 2, 1) }
	got, err := fit()
	if err != nil || got.Available != 2 || got.Device != profile {
		t.Fatalf("%+v %v", got, err)
	}
	b.Labels["gpu"] = "h100"
	if _, err := fit(); !errors.Is(err, quota.ErrExhausted) {
		t.Fatal(err)
	}
	spec.Tolerations = []v1.Toleration{{Key: "dedicated", Operator: v1.TolerationOpExists}}
	a.Status.Allocatable[v1.ResourceCPU] = resource.MustParse("3")
	if got, err := fit(); err != nil || got.Available != 2 {
		t.Fatalf("CPU %v %v", got, err)
	}
	a.Spec.Unschedulable = true
	if _, err := fit(); !errors.Is(err, quota.ErrExhausted) {
		t.Fatal(err)
	}
}
