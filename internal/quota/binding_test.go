package quota

import (
	"errors"
	"testing"
	"time"
)

func TestBindingChecks(t *testing.T) {
	now := time.Unix(1000, 0)
	n := Demand{InventoryEpoch: 2, Resource: ResourceGPU, Device: "nvidia.com/mig-1g", Cluster: "cluster", Units: 2, PerReplica: 2}
	b := Binding{Cluster: "cluster", TargetUID: "u", Generation: "4", NodeUID: "node", PodUID: "pod", Device: n.Device, Instance: "mig-a", Parent: "gpu-x", Layout: "3", ObservedAt: now}
	a := b
	a.Instance = "mig-b"
	check := func(x Binding) error {
		return n.ValidateBindings("u", "3", now.Add(-time.Second), now, []Binding{b, x})
	}
	if err := check(a); err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*Binding){func(x *Binding) { x.Instance = b.Instance }, func(x *Binding) { x.NodeUID = "other" }, func(x *Binding) { x.PodUID = "other" }, func(x *Binding) { x.Layout = "2" }, func(x *Binding) { x.ObservedAt = now.Add(-time.Minute) }, func(x *Binding) { x.TargetUID = "other" }, func(x *Binding) { x.Generation = "2" }} {
		other := a
		mutate(&other)
		if err := check(other); !errors.Is(err, ErrFenced) {
			t.Fatalf("accepted invalid binding %v", other)
		}
	}
}
