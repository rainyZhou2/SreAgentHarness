package quota

import (
	"math"
	"strconv"
	"strings"
	"time"
)

func (d Demand) ValidateBindings(uid, version string, dispatched, now time.Time, bindings []Binding) error {
	generation, err := strconv.ParseInt(version, 10, 64)
	if err != nil || generation < 1 || generation == math.MaxInt64 || uid == "" || dispatched.IsZero() || d.Units <= 0 || d.PerReplica <= 0 || int64(len(bindings)) != d.Units {
		return ErrFenced
	}
	expected := strconv.FormatInt(generation+1, 10)
	instances := map[string]bool{}
	parents := map[string]Binding{}
	nodes := map[string]string{}
	pods := map[string]int64{}
	for _, b := range bindings {
		if b.Cluster != d.Cluster || b.Device != d.Device || b.TargetUID != uid || b.Generation != expected || b.Instance == "" || b.Parent == "" || b.PodUID == "" || b.NodeUID == "" || instances[b.Instance] ||
			b.ObservedAt.Before(dispatched) || b.ObservedAt.After(now) || now.Sub(b.ObservedAt) > MaxObservationAge {
			return ErrFenced
		}
		if strings.HasPrefix(b.Device, "nvidia.com/mig-") {
			if b.Layout == "" || b.Instance == b.Parent {
				return ErrFenced
			}
		} else if b.Device != "nvidia.com/gpu" || b.Parent != b.Instance || b.Layout != "" {
			return ErrFenced
		}
		if parent, ok := parents[b.Parent]; ok && (parent.NodeUID != b.NodeUID || parent.Layout != b.Layout) {
			return ErrFenced
		}
		if prev := nodes[b.PodUID]; prev != "" && prev != b.NodeUID {
			return ErrFenced
		}
		parents[b.Parent] = b
		instances[b.Instance] = true
		nodes[b.PodUID] = b.NodeUID
		pods[b.PodUID]++
	}
	for _, units := range pods {
		if units != d.PerReplica {
			return ErrFenced
		}
	}
	return nil
}
