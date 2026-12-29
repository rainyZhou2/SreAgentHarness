package inventory

import (
	"context"
	"errors"
	"fmt"
	"time"

	v1 "k8s.io/api/core/v1"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/placement"
	"go-sre-harness/internal/quota"
)

const (
	MaxAge   = 30 * time.Second
	MaxSkew  = 15 * time.Second
	LeaseTTL = 20 * time.Second
)

var (
	ErrIncomplete = errors.New("incomplete or stale inventory")
	ErrBehind     = fmt.Errorf("%w: newer source watermark already published", ErrIncomplete)
	ErrScope      = errors.New("inventory scope mismatch")
	ErrFenced     = errors.New("inventory owner is not current")
)

type Watermark struct {
	Version string
	At      time.Time
}

type View struct {
	LoadUnits       int `json:"-"`
	NodesAt, PodsAt Watermark
	Nodes           []v1.Node
	Occupied        map[string]placement.Occupancy
}

func (v View) AsOf() time.Time {
	if v.PodsAt.At.Before(v.NodesAt.At) {
		return v.PodsAt.At
	}
	return v.NodesAt.At
}

func (v View) Validate(now time.Time) error {
	if v.Nodes == nil || v.Occupied == nil || v.NodesAt.Version == "" || v.PodsAt.Version == "" || v.NodesAt.At.After(now) || v.PodsAt.At.After(now) || now.Sub(v.AsOf()) > MaxAge || v.NodesAt.At.Sub(v.PodsAt.At).Abs() > MaxSkew {
		return ErrIncomplete
	}
	return nil
}

func (v View) Fit(req Request) (placement.Capacity, error) {
	if v.Nodes == nil || v.Occupied == nil {
		return placement.Capacity{}, ErrIncomplete
	}
	return placement.FitOccupied(req.Spec, v.Nodes, v.Occupied, req.PerReplica, req.Replicas)
}

func (v View) Reflects(d quota.Demand, bindings []quota.Binding) bool {
	nodes := make(map[string]string, len(v.Nodes))
	for i := range v.Nodes {
		n := &v.Nodes[i]
		nodes[string(n.UID)] = n.Name
	}
	for _, b := range bindings {
		name := nodes[b.NodeUID]
		if name == "" || v.Occupied[name].GPUs[v1.ResourceName(d.Device)][b.PodUID] != d.PerReplica {
			return false
		}
	}
	return len(bindings) > 0 && int64(len(bindings)) == d.Units
}

type Lease struct {
	ClusterUID, Owner string
	Epoch             int64
}

type Store interface {
	Rebalance(context.Context, Collector) ([]Lease, error)
	Acquire(context.Context, string, string) (Lease, error)
	Publish(context.Context, Lease, View) error
	Invalidate(context.Context, Lease) error
	Current(context.Context, string) (View, int64, error)
	Check(context.Context, string, int64, time.Time) error
}

type Request struct {
	TenantID, ClusterUID, TargetUID, PoolRef, PolicyRevision string
	Spec                                                     v1.PodSpec
	PerReplica, Replicas                                     int64
}

type Snapshot struct {
	SnapshotID, ScopeHash string
	OwnerEpoch            int64
	AsOf                  time.Time
	Complete              bool
	Capacity              placement.Capacity
}

type Reader struct {
	Store                Store
	TenantID, ClusterUID string
	Pools                map[string]string
}

func (r Reader) read(ctx context.Context, q Request) (View, Snapshot, error) {
	if q.TenantID == "" || q.TenantID != r.TenantID || q.ClusterUID == "" || q.ClusterUID != r.ClusterUID || q.TargetUID == "" || q.PolicyRevision == "" || r.Pools[q.PoolRef] == "" {
		return View{}, Snapshot{}, ErrScope
	}
	if err := ctx.Err(); err != nil {
		return View{}, Snapshot{}, err
	}
	v, epoch, err := r.Store.Current(ctx, r.ClusterUID)
	if err != nil {
		return View{}, Snapshot{}, err
	}
	if err := v.Validate(time.Now().UTC()); err != nil {
		return View{}, Snapshot{}, err
	}
	scope := cpkit.MustHash([]string{r.TenantID, r.ClusterUID, q.TargetUID, q.PoolRef, q.PolicyRevision, r.Pools[q.PoolRef]})
	id := cpkit.MustHash(struct {
		Scope       string
		Epoch       int64
		Nodes, Pods Watermark
	}{scope, epoch, v.NodesAt, v.PodsAt})
	return v, Snapshot{SnapshotID: id, ScopeHash: scope, OwnerEpoch: epoch, AsOf: v.AsOf(), Complete: true}, nil
}

func (r Reader) Readiness(ctx context.Context, q Request) (Snapshot, error) {
	_, snapshot, err := r.read(ctx, q)
	return snapshot, err
}

func (r Reader) Snapshot(ctx context.Context, q Request) (Snapshot, error) {
	v, snapshot, err := r.read(ctx, q)
	if err == nil {
		snapshot.Capacity, err = v.Fit(q)
	}
	return snapshot, err
}
