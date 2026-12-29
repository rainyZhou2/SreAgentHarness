package sre

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"time"

	v1 "k8s.io/api/core/v1"

	"go-sre-harness/internal/capability"
	inv "go-sre-harness/internal/inventory"
	"go-sre-harness/internal/placement"
	"go-sre-harness/internal/quota"
)

const replicaOwner = "sre-harness.io/replica-owner"

type autoscaler struct {
	Spec struct {
		Target struct{ Kind, Name, APIVersion string } `json:"scaleTargetRef"`
	} `json:"spec"`
}

func inventory[T any](ctx context.Context, k *kube, path string, limit int) ([]T, error) {
	q := url.Values{"limit": {"100"}}
	var items []T
	for {
		var page list[T]
		if err := k.c.Get(ctx, path, q, &page); err != nil {
			return nil, fmt.Errorf("read %s: %w", path, err)
		}
		if page.Items == nil || len(items)+len(page.Items) > limit {
			return nil, fmt.Errorf("incomplete inventory for %s", path)
		}
		items = append(items, page.Items...)
		if page.Metadata.Continue == "" {
			return items, nil
		}
		if len(page.Items) == 0 || q.Get("continue") == page.Metadata.Continue {
			return nil, fmt.Errorf("invalid pagination for %s", path)
		}
		q.Set("continue", page.Metadata.Continue)
	}
}

func (a *servingScale) checkOwnership(ctx context.Context, sp scalePlan, restore bool) error {
	m := sp.d.Metadata
	if m.Annotations[replicaOwner] != "sre-harness" || sp.d.Spec.Paused || m.DeletionTimestamp != nil {
		return capability.NotApplied("pool requires an active Deployment owned by sre-harness")
	}
	for _, f := range m.ManagedFields {
		if f.Subresource == "scale" && f.Manager != "sre-harness" {
			return capability.NotApplied("external scale manager detected")
		}
	}
	hpas, err := inventory[autoscaler](ctx, a.i.k, "/apis/autoscaling/v2/namespaces/"+sp.ns+"/horizontalpodautoscalers", 4096)
	if err != nil {
		return capability.BeforeWrite(err)
	}
	for _, h := range hpas {
		target := h.Spec.Target
		if target.Kind == "" || target.Name == "" {
			return capability.NotApplied("incomplete autoscaler target")
		}
		if target.Kind == "Deployment" && target.Name == sp.name {
			return capability.NotApplied("deployment is managed by an HPA")
		}
	}
	if stamp, exists := m.Annotations[scaleReceiptAnnotation]; exists {
		var receipt scaleReceipt
		if json.Unmarshal([]byte(stamp), &receipt) != nil || !receipt.matches(sp.d) {
			return capability.NotApplied("external change since previous scale, reconcile receipt first")
		}
		if !restore && receipt.IssuedAt != 0 {
			cooldown := sp.pool.Cooldown.D()
			if cooldown == 0 {
				cooldown = 2 * time.Minute
			}
			if time.Since(time.Unix(receipt.IssuedAt, 0)) < cooldown {
				return fmt.Errorf("%w: pool scale cooldown", quota.ErrExhausted)
			}
		}
	}
	return nil
}

func (a *servingScale) inventoryRequest(ctx context.Context, sp *scalePlan) (inv.Request, error) {
	var cluster struct {
		Metadata objMeta `json:"metadata"`
	}
	if err := a.i.k.c.Get(ctx, "/api/v1/namespaces/kube-system", nil, &cluster); err != nil {
		return inv.Request{}, err
	}
	if cluster.Metadata.UID == "" {
		return inv.Request{}, fmt.Errorf("missing cluster identity")
	}
	return inv.Request{TenantID: sp.tenantID, ClusterUID: cluster.Metadata.UID, TargetUID: sp.d.Metadata.UID, PoolRef: sp.pool.Ref, PolicyRevision: sp.policyRevision}, nil
}

func (a *servingScale) capacity(ctx context.Context, sp *scalePlan, gpr, delta int64) (quota.Quote, map[string]placement.DeviceUsage, error) {
	req, err := a.inventoryRequest(ctx, sp)
	if err != nil {
		return quota.Quote{}, nil, err
	}
	spec := sp.d.Spec.Template.Spec
	req.Spec, req.PerReplica, req.Replicas = spec, gpr, delta
	var fit placement.Capacity
	var pods []v1.Pod
	access := a.i.inventory
	if access != nil && access.mode == inventoryEnforce {
		snap, err := access.reader.Snapshot(ctx, req)
		if err != nil {
			return quota.Quote{}, nil, err
		}
		if !snap.Complete {
			return quota.Quote{}, nil, inv.ErrIncomplete
		}
		sp.snapshotID, sp.scopeHash = snap.SnapshotID, snap.ScopeHash
		sp.inventoryEpoch, sp.inventoryAt = snap.OwnerEpoch, snap.AsOf
		fit = snap.Capacity
		pods, err = inventory[v1.Pod](ctx, a.i.k, "/api/v1/namespaces/"+sp.ns+"/pods", 2000)
		if err != nil {
			return quota.Quote{}, nil, err
		}
	} else {
		nodes, err := inventory[v1.Node](ctx, a.i.k, "/api/v1/nodes", inv.MaxNodes)
		if err != nil {
			return quota.Quote{}, nil, err
		}
		pods, err = inventory[v1.Pod](ctx, a.i.k, "/api/v1/pods", inv.MaxPods)
		if err != nil {
			return quota.Quote{}, nil, err
		}
		fit, err = placement.Fit(spec, nodes, pods, gpr, delta)
		if access != nil {
			access.compare(ctx, req, fit, err)
		}
		if err != nil {
			return quota.Quote{}, nil, err
		}
	}
	if sp.inventoryEpoch != 0 || sp.svc.metric("replica_lifecycle") != "" {
		owned, err := a.deploymentPods(ctx, pods, sp.ns, sp.name, sp.d.Metadata.UID)
		if err != nil || len(owned) != sp.cur {
			return quota.Quote{}, nil, capability.NotApplied("cannot establish the deployment Pod UID baseline")
		}
		sp.podSetHash = podSetHash(owned)
	}
	pool := spec.NodeSelector["sre-harness.io/pool"]
	model := spec.NodeSelector["nvidia.com/gpu.product"]
	if pool == "" {
		pool = "*"
	}
	if model == "" {
		model = "*"
	}
	scope := fmt.Sprintf("%s/%s/%s/%s", req.ClusterUID, pool, model, fit.Device)
	return quota.Quote{InventoryAsOf: sp.inventoryAt, Demand: quota.Demand{InventoryEpoch: sp.inventoryEpoch, Cluster: req.ClusterUID, Device: fit.Device, PerReplica: gpr, Resource: quota.ResourceGPU, Scope: scope, Units: gpr * delta}, Nodes: fit.Nodes, Available: fit.Available}, fit.Usage, nil
}
