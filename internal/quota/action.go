package quota

import (
	"cmp"
	"fmt"
	"slices"
	"time"
)

const (
	ResourceTraffic    = "failover_rps"
	ResourceGPU        = "gpu_devices"
	ResourceHourlyCost = "hourly_usd_micros"
	MaxObservationAge  = 2 * time.Minute
)

type NodeCapacity struct {
	UID  string
	Name string
	Free int64
}

type Binding struct {
	Cluster    string    `json:"cluster"`
	Device     string    `json:"device"`
	TargetUID  string    `json:"target_uid"`
	Generation string    `json:"generation"`
	PodUID     string    `json:"pod_uid"`
	NodeUID    string    `json:"node_uid"`
	Instance   string    `json:"instance"`
	Parent     string    `json:"parent"`
	Layout     string    `json:"layout,omitempty"`
	ObservedAt time.Time `json:"observed_at"`
}

type Demand struct {
	InventoryEpoch int64  `json:"inventory_epoch,omitempty"`
	Cluster        string `json:"cluster,omitempty"`
	Device         string `json:"device,omitempty"`
	PerReplica     int64  `json:"per_replica,omitempty"`
	Resource       string `json:"resource"`
	Scope          string `json:"scope"`
	Units          int64  `json:"units"`
}

type Quote struct {
	InventoryAsOf time.Time      `json:"-"`
	PhysicalLimit int64          `json:"physical_limit,omitempty"`
	Nodes         []NodeCapacity `json:"-"`
	Demand
	Available  int64     `json:"available"`
	ObservedAt time.Time `json:"observed_at"`
}

func ActionResource(resource string) bool {
	return resource == ResourceTraffic || resource == ResourceGPU || resource == ResourceHourlyCost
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
		if q.InventoryEpoch != 0 || !q.InventoryAsOf.IsZero() {
			if q.Resource != ResourceGPU || q.Cluster == "" || q.InventoryEpoch < 1 || q.InventoryAsOf.IsZero() || q.ObservedAt.After(q.InventoryAsOf) {
				return nil, fmt.Errorf("%w: incomplete inventory fence", ErrInvalid)
			}
		}
		if q.Resource == ResourceTraffic {
			if q.Cluster == "" || q.Device != "" || q.PerReplica != 0 || len(q.Nodes) != 0 {
				return nil, fmt.Errorf("%w: invalid remote capacity", ErrInvalid)
			}
		} else if q.Cluster != "" || q.PerReplica != 0 || q.Device != "" || len(q.Nodes) != 0 {
			if q.Resource != ResourceGPU || q.Cluster == "" || q.Device == "" || q.PerReplica < 1 || q.Units%q.PerReplica != 0 || len(q.Nodes) == 0 {
				return nil, fmt.Errorf("%w: invalid node placement", ErrInvalid)
			}
			seen := map[string]bool{}
			for _, n := range q.Nodes {
				if n.UID == "" || seen[n.UID] || n.Free < 0 {
					return nil, fmt.Errorf("%w: invalid node capacity", ErrInvalid)
				}
				seen[n.UID] = true
			}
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
