package sre

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"slices"
	"strconv"
	"time"

	"golang.org/x/sync/errgroup"
	"golang.org/x/time/rate"

	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/cpkit"
	inv "go-sre-harness/internal/inventory"
	"go-sre-harness/internal/obs"
	"go-sre-harness/internal/placement"
	"go-sre-harness/internal/plugin"
	"go-sre-harness/internal/quota"
)

const (
	inventoryEnforce = "enforce"
	inventoryShadow  = "shadow"
)

var errInventoryNotWired = fmt.Errorf("sre: inventory requires control-store access: %w", inv.ErrIncomplete)

type InventoryConfig struct {
	Mode       string                 `json:"mode"`
	ClusterUID string                 `json:"cluster_uid"`
	Shard      uint8                  `json:"shard,omitempty"`
	Source     *capability.HTTPConfig `json:"source,omitempty"`
}

type inventoryAccess struct {
	mode   string
	reader inv.Reader
	source *inventorySource
	log    *slog.Logger
	sample *rate.Limiter
}

func configureInventory(h *plugin.Host, cfg Config) (*inventoryAccess, error) {
	if cfg.AIInfra == nil || cfg.AIInfra.Inventory == nil {
		return nil, nil
	}
	c := cfg.AIInfra.Inventory
	if h == nil {
		return nil, errInventoryNotWired
	}
	if c.Shard > 63 {
		return nil, errors.New("sre: inventory shard must be 0..63")
	}
	if cfg.Tenant == "" || cfg.Kubernetes == nil || len(cfg.AIInfra.Inference) == 0 || len(c.ClusterUID) == 0 || len(c.ClusterUID) > 256 || c.Mode != inventoryEnforce && c.Mode != inventoryShadow {
		return nil, fmt.Errorf("sre: inventory requires a tenant, cluster_uid, Kubernetes, inference and mode shadow or enforce")
	}
	service, _ := h.Lookup("inventory")
	db, ok := service.(inv.Store)
	if !ok {
		return nil, errInventoryNotWired
	}
	a := &inventoryAccess{mode: c.Mode, reader: inv.Reader{Store: db, TenantID: cfg.Tenant, ClusterUID: c.ClusterUID}, log: h.Log, sample: rate.NewLimiter(rate.Every(time.Minute), 1)}
	if a.log == nil {
		a.log = slog.Default()
	}
	if c.Source != nil {
		conf := *c.Source
		if conf.Impersonate != nil || conf.TokenFile == "" && conf.TokenEnv == "" || conf.TokenFile != "" && conf.TokenFile == cfg.Kubernetes.TokenFile || conf.TokenEnv != "" && conf.TokenEnv == cfg.Kubernetes.TokenEnv {
			return nil, fmt.Errorf("sre: inventory source requires independent read-only credentials")
		}
		client, err := capability.NewPinnedClient(conf)
		if err != nil {
			return nil, fmt.Errorf("sre: inventory source: %w", err)
		}
		a.source = newInventorySource(client, c.ClusterUID)
	}
	if h.Metrics != nil {
		a.registerMetrics(h.Metrics.Reg, strconv.Itoa(int(c.Shard)))
	}
	return a, nil
}

func (a *inventoryAccess) registerMetrics(reg *obs.Registry, shard string) {
	const age = "harness_inventory_watermark_age_seconds"
	const incomplete = "harness_inventory_incomplete_clusters"
	reg.Describe(age, "Age of the current inventory by resource type.")
	reg.Collect(incomplete, "Unavailable or incomplete inventory snapshots.", func(ctx context.Context, emit func(string, map[string]string, float64)) {
		child, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		v, _, err := a.reader.Store.Current(child, a.reader.ClusterUID)
		if err != nil {
			emit(incomplete, map[string]string{"shard": shard}, 1)
			return
		}
		emit(incomplete, map[string]string{"shard": shard}, 0)
		emit(age, map[string]string{"shard": shard, "kind": "nodes"}, time.Since(v.NodesAt.At).Seconds())
		emit(age, map[string]string{"shard": shard, "kind": "pods"}, time.Since(v.PodsAt.At).Seconds())
	})
}

type inventorySet struct {
	*capability.Set
	access *inventoryAccess
}

func (s *inventorySet) RunWork(ctx context.Context, env plugin.WorkEnv) error {
	g, child := errgroup.WithContext(ctx)
	g.Go(func() error { return s.Set.RunWork(child, env) })
	g.Go(func() error { return s.access.run(child) })
	return g.Wait()
}

func (a *inventoryAccess) run(ctx context.Context) error {
	failures := 0
	owner := cpkit.NewID()
	for ctx.Err() == nil {
		claim, cancel := context.WithTimeout(ctx, 4*time.Second)
		lease, err := a.reader.Store.Acquire(claim, a.reader.ClusterUID, owner)
		cancel()
		if err == nil {
			err = a.collect(ctx, lease, &failures)
			cleanup, release := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
			invalidateErr := a.reader.Store.Invalidate(cleanup, lease)
			release()
			if invalidateErr != nil && !errors.Is(invalidateErr, inv.ErrFenced) {
				a.log.Error("inventory invalidation failed", "cause", inventoryCause(invalidateErr))
			}
			a.source.idx = nil
		}
		if ctx.Err() != nil {
			break
		}
		delay := time.Second*3 + time.Duration(rand.Int64N(int64(time.Second)))
		if !errors.Is(err, inv.ErrFenced) {
			failures = min(failures+1, 6)
			delay = inventoryRetry(err, failures)
			a.log.Warn("inventory unavailable", "cause", inventoryCause(err), "retry_after", delay)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
	return ctx.Err()
}

func (a *inventoryAccess) collect(ctx context.Context, lease inv.Lease, failures *int) error {
	g, child := errgroup.WithContext(ctx)
	g.Go(func() error {
		ticker := time.NewTicker(inv.LeaseTTL / 3)
		defer ticker.Stop()
		for {
			select {
			case <-child.Done():
				return child.Err()
			case <-ticker.C:
				renew, cancel := context.WithTimeout(child, 4*time.Second)
				next, err := a.reader.Store.Acquire(renew, lease.ClusterUID, lease.Owner)
				cancel()
				if err != nil {
					return err
				}
				if lease != next {
					return inv.ErrFenced
				}
			}
		}
	})
	g.Go(func() error {
		cold, cancel := context.WithTimeout(child, 10*time.Minute)
		err := a.source.bootstrap(cold)
		cancel()
		if err != nil {
			return err
		}
		for {
			view, err := a.source.advance(child)
			if err != nil {
				return err
			}
			publish, cancel := context.WithTimeout(child, 4*time.Second)
			err = a.reader.Store.Publish(publish, lease, view)
			cancel()
			if err != nil {
				return err
			}
			*failures = 0
		}
	})
	return g.Wait()
}

func (a *inventoryAccess) compare(ctx context.Context, req inv.Request, legacy placement.Capacity, oldErr error) {
	if a.mode != inventoryShadow || rand.IntN(100) != 0 || !a.sample.Allow() {
		return
	}
	child, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	snap, err := a.reader.Snapshot(child, req)
	state := "equal"
	switch {
	case !snap.Complete:
		state = "incomplete"
	case err == nil && oldErr != nil || snap.Capacity.Available > legacy.Available:
		state = "more_permissive"
	case (err == nil) != (oldErr == nil) || errors.Is(err, quota.ErrExhausted) != errors.Is(oldErr, quota.ErrExhausted) || !samePlacement(legacy, snap.Capacity):
		state = "different"
	}
	a.log.Info("inventory shadow comparison", "result", state, "as_of", snap.AsOf, "epoch", snap.OwnerEpoch)
}

func samePlacement(a, b placement.Capacity) bool {
	if a.Available != b.Available || a.Device != b.Device || len(a.Nodes) != len(b.Nodes) {
		return false
	}
	byUID := map[string]quota.NodeCapacity{}
	for _, n := range a.Nodes {
		byUID[n.UID] = n
	}
	return !slices.ContainsFunc(b.Nodes, func(n quota.NodeCapacity) bool {
		left, right := a.Usage[n.UID], b.Usage[n.UID]
		return byUID[n.UID] != n || left.Allocatable != right.Allocatable || !maps.Equal(left.RequestedByPod, right.RequestedByPod)
	})
}
