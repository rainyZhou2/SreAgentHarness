package placement

import (
	"fmt"
	"maps"
	"math"
	"strings"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	resources "k8s.io/component-helpers/resource"
	scheduling "k8s.io/component-helpers/scheduling/corev1"
	"k8s.io/component-helpers/scheduling/corev1/nodeaffinity"
	"k8s.io/klog/v2"

	"go-sre-harness/internal/quota"
)

type DeviceUsage struct {
	Allocatable    int64
	RequestedByPod map[string]int64
}

type Capacity struct {
	Usage     map[string]DeviceUsage
	Device    string
	Nodes     []quota.NodeCapacity
	Available int64
}

func IsGPU(name v1.ResourceName) bool {
	return name == "nvidia.com/gpu" || strings.HasPrefix(string(name), "nvidia.com/mig-")
}

func requests(p *v1.Pod) v1.ResourceList {
	for _, cs := range [][]v1.Container{p.Spec.Containers, p.Spec.InitContainers} {
		for i := range cs {
			r := &cs[i].Resources
			for name, q := range r.Limits {
				if _, ok := r.Requests[name]; !ok {
					if r.Requests == nil {
						r.Requests = v1.ResourceList{}
					}
					r.Requests[name] = q.DeepCopy()
				}
			}
		}
	}
	req := resources.PodRequests(p, resources.PodResourcesOptions{UseStatusResources: true})
	req[v1.ResourcePods] = *resource.NewQuantity(1, resource.DecimalSI)
	return req
}

func PodRequests(p *v1.Pod) (string, v1.ResourceList) {
	if p.Status.Phase == v1.PodFailed || p.Status.Phase == v1.PodSucceeded {
		return "", nil
	}
	node := p.Spec.NodeName
	if node == "" {
		node = p.Status.NominatedNodeName
	}
	return node, requests(p.DeepCopy())
}

type Occupancy struct {
	Resources v1.ResourceList
	GPUs      map[v1.ResourceName]map[string]int64
}

func FitOccupied(spec v1.PodSpec, nodes []v1.Node, occupied map[string]Occupancy, perReplica, replicas int64) (Capacity, error) {
	return fit(spec, nodes, perReplica, replicas, func(device v1.ResourceName, free map[string]v1.ResourceList, requested map[string]map[string]int64) error {
		if q := occupied[""].Resources[device]; q.Sign() > 0 {
			return fmt.Errorf("%w: unassigned GPU workload pending", quota.ErrExhausted)
		}
		for node, remaining := range free {
			for key, q := range occupied[node].Resources {
				v := remaining[key]
				v.Sub(q)
				remaining[key] = v
			}
			requested[node] = maps.Clone(occupied[node].GPUs[device])
		}
		return nil
	})
}

func Fit(spec v1.PodSpec, nodes []v1.Node, pods []v1.Pod, perReplica, replicas int64) (Capacity, error) {
	return fit(spec, nodes, perReplica, replicas, func(device v1.ResourceName, free map[string]v1.ResourceList, requested map[string]map[string]int64) error {
		for j := range pods {
			p := &pods[j]
			node, used := PodRequests(p)
			if used == nil {
				continue
			}
			remaining, ok := free[node]
			if !ok && node != "" {
				continue
			}

			if node == "" {
				if q := used[device]; q.Sign() > 0 {
					return fmt.Errorf("%w: unassigned GPU workload pending", quota.ErrExhausted)
				}
				continue
			}
			if q := used[device]; q.Sign() > 0 {
				units, exact := q.AsInt64()
				if !exact {
					return fmt.Errorf("invalid Pod GPU request")
				}
				if requested[node] == nil {
					requested[node] = make(map[string]int64)
				}
				if _, seen := requested[node][string(p.UID)]; seen && p.UID != "" {
					return fmt.Errorf("duplicate GPU workload in inventory")
				}
				requested[node][string(p.UID)] = units
			}
			for key, q := range used {
				v := remaining[key]
				v.Sub(q)
				remaining[key] = v
			}
		}

		return nil
	})
}

func fit(spec v1.PodSpec, nodes []v1.Node, perReplica, replicas int64, load func(v1.ResourceName, map[string]v1.ResourceList, map[string]map[string]int64) error) (Capacity, error) {
	var out Capacity
	if perReplica < 1 || replicas < 1 || replicas > math.MaxInt64/perReplica {
		return out, fmt.Errorf("invalid replica demand")
	}
	if spec.NodeName != "" || len(spec.ResourceClaims) > 0 || spec.SchedulerName != "" && spec.SchedulerName != v1.DefaultSchedulerName ||
		spec.Affinity != nil && (spec.Affinity.PodAffinity != nil || spec.Affinity.PodAntiAffinity != nil) {
		return out, fmt.Errorf("unsupported scheduling constraints")
	}
	for _, c := range spec.TopologySpreadConstraints {
		if c.WhenUnsatisfiable == v1.DoNotSchedule {
			return out, fmt.Errorf("hard topology spread requires scheduler evaluation")
		}
	}
	target := &v1.Pod{Spec: *spec.DeepCopy()}
	demand := requests(target)
	for n, q := range demand {
		if !IsGPU(n) || q.IsZero() {
			continue
		}
		if val, ok := q.AsInt64(); !ok || val != perReplica || out.Device != "" {
			return out, fmt.Errorf("GPU requests do not match gpus_per_replica")
		}
		out.Device = string(n)
	}
	if out.Device == "" {
		return out, fmt.Errorf("missing GPU request in Deployment template")
	}
	match := nodeaffinity.GetRequiredNodeAffinity(target)
	free := make(map[string]v1.ResourceList)
	for j := range nodes {
		n := &nodes[j]
		if n.UID == "" || n.Name == "" || n.Spec.Unschedulable || n.DeletionTimestamp != nil {
			continue
		}
		ready := false
		for _, c := range n.Status.Conditions {
			if c.Type == v1.NodeReady {
				ready = c.Status == v1.ConditionTrue
			}
		}
		if !ready {
			continue
		}
		ok, err := match.Match(n)
		if err != nil {
			return out, err
		}
		if !ok {
			continue
		}
		_, blocked := scheduling.FindMatchingUntoleratedTaint(klog.Background(), n.Spec.Taints, spec.Tolerations, func(t *v1.Taint) bool {
			return t.Effect == v1.TaintEffectNoSchedule || t.Effect == v1.TaintEffectNoExecute
		}, false)
		if blocked {
			continue
		}
		if _, ok := free[n.Name]; ok {
			return out, fmt.Errorf("duplicate node in inventory")
		}
		if n.Status.Allocatable != nil {
			free[n.Name] = n.Status.Allocatable.DeepCopy()
		}
	}
	requested := make(map[string]map[string]int64)
	if err := load(v1.ResourceName(out.Device), free, requested); err != nil {
		return out, err
	}
	for j := range nodes {
		n := &nodes[j]
		remaining, ok := free[n.Name]
		if !ok {
			continue
		}
		slots := int64(math.MaxInt32)
		for name, q := range demand {
			if q.Sign() <= 0 {
				continue
			}
			v := remaining[name]
			if v.Cmp(q) < 0 {
				slots = 0
				break
			}
			// Compare exact Kubernetes quantities, including fractional CPU and binary memory.
			lo, hi := int64(1), slots
			for lo < hi {
				mid := lo + (hi-lo+1)/2
				total := q.DeepCopy()
				total.Mul(mid)
				if total.Cmp(v) <= 0 {
					lo = mid
				} else {
					hi = mid - 1
				}
			}
			slots = lo
		}
		if slots == 0 {
			continue
		}
		if slots > (math.MaxInt64-out.Available)/perReplica {
			return out, fmt.Errorf("invalid allocatable capacity")
		}
		total := n.Status.Allocatable[v1.ResourceName(out.Device)]
		allocatable, exact := total.AsInt64()
		if !exact {
			return out, fmt.Errorf("invalid device quantities in inventory")
		}
		if out.Usage == nil {
			out.Usage = make(map[string]DeviceUsage)
		}
		if _, duplicate := out.Usage[string(n.UID)]; duplicate {
			return out, fmt.Errorf("duplicate node UID in inventory")
		}
		out.Usage[string(n.UID)] = DeviceUsage{Allocatable: allocatable, RequestedByPod: requested[n.Name]}
		out.Nodes = append(out.Nodes, quota.NodeCapacity{UID: string(n.UID), Name: n.Name, Free: slots * perReplica})
		out.Available += slots * perReplica
	}
	if out.Available < replicas*perReplica {
		return out, fmt.Errorf("%w: %d schedulable replicas of %d requested (%d %s per replica)", quota.ErrExhausted, out.Available/perReplica, replicas, perReplica, out.Device)
	}
	return out, nil
}
