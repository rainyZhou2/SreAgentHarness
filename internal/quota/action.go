package quota

import (
	"cmp"
	"fmt"
	"slices"
	"time"
)

const (
	ResourceGPU        = "gpu_devices"
	ResourceHourlyCost = "hourly_usd_micros"
	MaxObservationAge  = 2 * time.Minute
)

type Demand struct {
	Resource string `json:"resource"`
	Scope    string `json:"scope"`
	Units    int64  `json:"units"`
}

type Quote struct {
	Demand
	Available  int64     `json:"available"`
	ObservedAt time.Time `json:"observed_at"`
}

func ActionResource(resource string) bool {
	return resource == ResourceGPU || resource == ResourceHourlyCost
}

func CompareDemand(a, b Demand) int {
	if c := cmp.Compare(a.Resource, b.Resource); c != 0 {
		return c
	}
	return cmp.Compare(a.Scope, b.Scope)
}

// Demands returns the immutable part of the quotes in budget lock order.
func Demands(quotes []Quote) ([]Demand, error) {
	var needs []Demand
	for _, q := range quotes {
		if !ActionResource(q.Resource) || q.Scope == "" || q.Units <= 0 || q.Available < 0 || q.ObservedAt.IsZero() {
			return nil, fmt.Errorf("%w: invalid action resource quote", ErrInvalid)
		}
		needs = append(needs, q.Demand)
	}
	slices.SortFunc(needs, CompareDemand)
	for j := 1; j < len(needs); j++ {
		if CompareDemand(needs[j-1], needs[j]) == 0 {
			return nil, fmt.Errorf("%w: duplicate resource budget", ErrInvalid)
		}
	}
	return needs, nil
}
