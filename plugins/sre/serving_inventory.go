package sre

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"time"

	v1 "k8s.io/api/core/v1"

	"go-sre-harness/internal/capability"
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

func (a *servingScale) capacity(ctx context.Context, sp scalePlan, gpr, delta int64) (quota.Quote, error) {
	var cluster struct {
		Metadata objMeta `json:"metadata"`
	}
	if err := a.i.k.c.Get(ctx, "/api/v1/namespaces/kube-system", nil, &cluster); err != nil {
		return quota.Quote{}, err
	}
	if cluster.Metadata.UID == "" {
		return quota.Quote{}, fmt.Errorf("missing cluster identity")
	}
	nodes, err := inventory[v1.Node](ctx, a.i.k, "/api/v1/nodes", 10000)
	if err != nil {
		return quota.Quote{}, err
	}
	pods, err := inventory[v1.Pod](ctx, a.i.k, "/api/v1/pods", 100000)
	if err != nil {
		return quota.Quote{}, err
	}
	spec := sp.d.Spec.Template.Spec
	fit, err := placement.Fit(spec, nodes, pods, gpr, delta)
	if err != nil {
		return quota.Quote{}, err
	}
	pool := spec.NodeSelector["sre-harness.io/pool"]
	model := spec.NodeSelector["nvidia.com/gpu.product"]
	if pool == "" {
		pool = "*"
	}
	if model == "" {
		model = "*"
	}
	scope := fmt.Sprintf("%s/%s/%s/%s", cluster.Metadata.UID, pool, model, fit.Device)
	return quota.Quote{Demand: quota.Demand{Cluster: cluster.Metadata.UID, Device: fit.Device, PerReplica: gpr, Resource: quota.ResourceGPU, Scope: scope, Units: gpr * delta}, Nodes: fit.Nodes, Available: fit.Available}, nil
}
