package inventory

import (
	"errors"
	"maps"
	"slices"
	"testing"
	"time"
)

func TestAssignInventoryByCapacityAndUID(t *testing.T) {
	uids := []string{"sa", "sb", "sc", "sd", "se", "sf", "sg", "sh"}
	a := Collector{ID: "a", Capacity: 1, Clusters: uids}
	b := Collector{ID: "b", Capacity: 3, Clusters: slices.Clone(uids)}
	plan, err := Assign([]Collector{a, b}, nil)
	if err != nil {
		t.Fatal(err)
	}
	large := 0
	for _, id := range plan {
		if id == "b" {
			large++
		}
	}
	if len(plan) != 8 || large != 6 {
		t.Fatal(plan)
	}
	slices.Reverse(b.Clusters)
	shuffled, err := Assign([]Collector{b, a}, nil)
	if err != nil || !maps.Equal(plan, shuffled) {
		t.Fatal(plan, shuffled, err)
	}
	loads := map[string]int{"sa": 32}
	b.Clusters = append(b.Clusters, "private")
	weighted, err := Assign([]Collector{a, b}, loads)
	if err != nil || weighted["sa"] != "b" || weighted["private"] != "b" || weighted["sb"] != "a" {
		t.Fatal(weighted, err)
	}
	if LoadUnits(30000, 0, time.Second) <= LoadUnits(100, 0, time.Second) || LoadUnits(100, 200, time.Second) <= LoadUnits(100, 0, time.Second) {
		t.Fatal("load is independent of object count or updates")
	}
	for _, bad := range []Collector{{ID: "x", Capacity: 1, Clusters: []string{"aa", "aa"}}, {ID: "x", Clusters: uids}, {Capacity: 1, Clusters: uids}, {ID: "x", Capacity: 1, Clusters: []string{" "}}} {
		if _, err := Assign([]Collector{bad}, nil); !errors.Is(err, ErrScope) {
			t.Errorf("invalid collector accepted: %+v", bad)
		}
	}
}
