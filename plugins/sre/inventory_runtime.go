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
	"strings"
	"sync"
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

type InventorySourceConfig struct {
	ClusterUID string                `json:"cluster_uid"`
	Source     capability.HTTPConfig `json:"source"`
}

type InventoryConfig struct {
	CapacityWeight    *int                    `json:"capacity_weight,omitempty"`
	AdditionalSources []InventorySourceConfig `json:"additional_sources,omitempty"`
	Mode              string                  `json:"mode"`
	ClusterUID        string                  `json:"cluster_uid"`
	Shard             uint8                   `json:"shard,omitempty"`
	Source            *capability.HTTPConfig  `json:"source,omitempty"`
}

type inventoryAccess struct {
	mode     string
	reader   inv.Reader
	sources  map[string]*inventorySource
	capacity int
	log      *slog.Logger
	sample   *rate.Limiter
	events   *obs.Counter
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
	if cfg.Tenant == "" || cfg.Kubernetes == nil || len(cfg.AIInfra.Inference) == 0 || !inv.ValidClusterUID(c.ClusterUID) || c.Mode != inventoryEnforce && c.Mode != inventoryShadow {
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
	a.capacity = 1
	if c.CapacityWeight != nil {
		a.capacity = *c.CapacityWeight
	}
	if a.capacity < 1 || a.capacity > inv.MaxCapacity || len(c.AdditionalSources) >= inv.MaxClusters || (c.Source == nil && (len(c.AdditionalSources) > 0 || c.CapacityWeight != nil)) {
		return nil, errors.New("sre: inventory collection requires a primary source, weight 1..10000 and at most 64 clusters")
	}
	if c.Source != nil {
		a.sources = make(map[string]*inventorySource, len(c.AdditionalSources)+1)
		configs := append([]InventorySourceConfig{{ClusterUID: c.ClusterUID, Source: *c.Source}}, c.AdditionalSources...)
		for _, endpoint := range configs {
			uid, conf := endpoint.ClusterUID, endpoint.Source
			if !inv.ValidClusterUID(uid) || a.sources[uid] != nil {
				return nil, errors.New("sre: inventory requires unique cluster UIDs")
			}
			if conf.Impersonate != nil || conf.TokenFile == "" && conf.TokenEnv == "" || conf.TokenFile != "" && conf.TokenFile == cfg.Kubernetes.TokenFile || conf.TokenEnv != "" && conf.TokenEnv == cfg.Kubernetes.TokenEnv {
				return nil, errors.New("sre: inventory source requires independent read-only credentials")
			}
			for key := range conf.Headers {
				if strings.EqualFold(key, "Authorization") || strings.HasPrefix(strings.ToLower(key), "impersonate-") {
					return nil, errors.New("sre: inventory source may not override collector identity")
				}
			}
			client, err := capability.NewPinnedClient(conf)
			if err != nil {
				return nil, fmt.Errorf("sre: inventory source: %w", err)
			}
			a.sources[uid] = newInventorySource(client, uid)
		}
	}
	if h.Metrics != nil {
		a.registerMetrics(h.Metrics.Reg, strconv.Itoa(int(c.Shard)))
	}
	return a, nil
}

func (a *inventoryAccess) registerMetrics(reg *obs.Registry, shard string) {
	if len(a.sources) > 0 {
		events := reg.Counter("harness_inventory_collector_events_total", "Collector assignments, ready views and interruptions.", "event")
		a.events = &events
	}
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

func (a *inventoryAccess) report(event string) {
	if a.events != nil {
		a.events.Inc(event)
	}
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

type collectorTask struct {
	lease    inv.Lease
	cancel   context.CancelFunc
	retryAt  time.Time
	failures int
}

type collectorExit struct {
	lease     inv.Lease
	published bool
	err       error
}

func (a *inventoryAccess) run(ctx context.Context) error {
	owner := cpkit.NewID()
	tasks := make(map[string]*collectorTask, len(a.sources))
	for uid := range a.sources {
		tasks[uid] = &collectorTask{}
	}
	exits := make(chan collectorExit, len(tasks))
	var wg sync.WaitGroup
	defer func() {
		wg.Wait()
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		if _, err := a.reader.Store.Rebalance(cleanup, inv.Collector{ID: owner, Capacity: a.capacity}); err != nil {
			a.log.Warn("inventory membership withdrawal failed", "cause", inventoryCause(err))
		}
	}()
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case exit := <-exits:
			task := tasks[exit.lease.ClusterUID]
			task.cancel()
			task.cancel = nil
			if errors.Is(exit.err, inv.ErrFenced) {
				a.report("fenced")
			}
			if exit.published {
				task.failures = 0
			}
			if ctx.Err() == nil && !errors.Is(exit.err, inv.ErrFenced) && !errors.Is(exit.err, context.Canceled) {
				a.report("source_error")
				task.failures = min(task.failures+1, 6)
				delay := inventoryRetry(exit.err, task.failures)
				task.retryAt = time.Now().Add(delay)
				a.log.Warn("inventory source unavailable", "cluster_uid", exit.lease.ClusterUID, "epoch", exit.lease.Epoch, "cause", inventoryCause(exit.err), "retry_after", delay)
			}
		case <-timer.C:
			member := inv.Collector{ID: owner, Capacity: a.capacity}
			for uid, task := range tasks {
				if !time.Now().Before(task.retryAt) {
					member.Clusters = append(member.Clusters, uid)
				}
			}
			claim, cancel := context.WithTimeout(ctx, 4*time.Second)
			leases, err := a.reader.Store.Rebalance(claim, member)
			cancel()
			timer.Reset(inv.LeaseTTL/4 + time.Duration(rand.Int64N(int64(time.Second))))
			if err != nil {
				if ctx.Err() == nil {
					a.report("rebalance_error")
					a.log.Warn("inventory rebalance failed", "cause", inventoryCause(err))
				}
				continue
			}
			assigned := make(map[string]inv.Lease, len(leases))
			for _, l := range leases {
				assigned[l.ClusterUID] = l
			}
			for uid, task := range tasks {
				lease, ok := assigned[uid]
				if task.cancel != nil {
					if lease != task.lease {
						task.cancel()
					}
					continue
				}
				if !ok {
					continue
				}
				child, stop := context.WithCancel(ctx)
				task.lease, task.cancel = lease, stop
				a.report("assigned")
				wg.Go(func() { exits <- a.collect(child, lease) })
			}
		}
	}
}

func (a *inventoryAccess) collect(ctx context.Context, lease inv.Lease) (result collectorExit) {
	result.lease = lease
	source := a.sources[lease.ClusterUID]
	defer func() {
		source.idx = nil
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		if err := a.reader.Store.Invalidate(cleanup, lease); err != nil && !errors.Is(err, inv.ErrFenced) {
			a.log.Error("inventory invalidation failed", "cluster_uid", lease.ClusterUID, "epoch", lease.Epoch, "cause", inventoryCause(err))
		}
	}()
	cold, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	if result.err = source.bootstrap(cold); result.err != nil {
		return result
	}
	op := cold
	for {
		view, err := source.advance(op)
		if err != nil {
			result.err = err
			return result
		}
		publish, done := context.WithTimeout(op, 4*time.Second)
		err = a.reader.Store.Publish(publish, lease, view)
		done()
		if errors.Is(err, inv.ErrBehind) && !result.published {
			continue
		}
		if err != nil {
			result.err = err
			return result
		}
		if !result.published {
			cancel()
			op = ctx
			result.published = true
			a.report("ready")
			a.log.Info("inventory shard ready", "cluster_uid", lease.ClusterUID, "epoch", lease.Epoch, "load_units", view.LoadUnits, "as_of", view.AsOf())
		}
	}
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
