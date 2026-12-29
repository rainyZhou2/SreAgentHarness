package sre

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/quota"
)

type servingScale struct {
	i          *inference
	pool       string
	configHash string
}

func (a *servingScale) Descriptor() action.Descriptor {
	return action.Descriptor{Name: "serving.scale_" + a.pool, Version: "6" + a.configHash, ResourceKinds: []string{"deployment"},
		Risk:        domain.RiskR2,
		Description: "Set the replicas of the " + a.pool + " pool of a prefill/decode-separated inference service, within its capacity and cost guards.",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"replicas":{"type":"integer","minimum":1}},` +
			`"required":["replicas"],"additionalProperties":false}`),
		IdempotencyMode: action.IdemQueryBeforeRetry, SupportsDryRun: true, SupportsRollback: true, Compensation: "serving.scale_" + a.pool,
		RequiredFacts: []string{"replicas"}, VersionFact: "generation",
		BlastRadius: "one_serving_pool", Timeout: 30 * time.Second}
}

type scalePlan struct {
	tenantID, policyRevision string
	snapshotID, scopeHash    string
	inventoryEpoch           int64
	inventoryAt              time.Time
	svc                      InferenceService
	pool                     *ServingPool
	ns, name                 string
	d                        k8sDeployment
	cur, to                  int
	resources                []quota.Quote
	deviceDigest             string
	podSetHash               string
}

func (a *servingScale) plan(ctx context.Context, p action.Plan) (scalePlan, error) {
	sp := scalePlan{tenantID: p.TenantID, policyRevision: p.PolicyVersion}
	if access := a.i.inventory; access != nil && p.TenantID != access.reader.TenantID {
		return sp, capability.NotApplied("inventory tenant mismatch")
	}
	svc := a.i.byRef[a.i.pools[p.TargetRef]]
	sp.svc, sp.pool = svc, svc.Prefill
	if a.pool == "decode" {
		sp.pool = svc.Decode
	}
	if sp.pool == nil || sp.pool.Ref != p.TargetRef {
		return sp, capability.NotApplied("not a configured %s pool deployment", a.pool)
	}
	if p.TargetUID == "" || p.TargetVersion == "" {
		return sp, capability.NotApplied("pool deployment UID and generation are required")
	}
	var err error
	var args struct {
		Replicas *int `json:"replicas"`
	}
	if err := parseArgs(p, &args); err != nil {
		return sp, err
	}
	if args.Replicas == nil {
		return sp, capability.NotApplied("replicas is required")
	}
	sp.to = *args.Replicas
	if sp.to < sp.pool.MinReplicas || sp.to > sp.pool.MaxReplicas {
		return sp, capability.NotApplied("replicas must be within [%d, %d] for the %s pool", sp.pool.MinReplicas, sp.pool.MaxReplicas, a.pool)
	}
	if sp.ns, sp.name, err = a.i.k.nsName(sp.pool.Ref, "deployment"); err != nil {
		return sp, capability.NotApplied("%v", err)
	}
	if sp.d, err = a.i.k.deployment(ctx, sp.ns, sp.name); err != nil {
		return sp, err // a failed read: nothing was sent
	}
	if sp.d.Metadata.Generation < 1 || sp.d.Metadata.ResourceVersion == "" {
		return sp, capability.NotApplied("missing pool deployment version")
	}
	if err := pinned(p, sp.d); err != nil {
		return sp, err
	}
	sp.cur = int(sp.d.replicas())
	status := sp.d.Status
	if status.ObservedGeneration != sp.d.Metadata.Generation || status.Replicas != sp.d.replicas() || status.UpdatedReplicas != status.Replicas || status.AvailableReplicas < status.Replicas {
		return sp, capability.NotApplied("previous pool rollout has not converged")
	}
	if err := a.checkOwnership(ctx, sp, p.CompensatesID != ""); err != nil {
		return sp, err
	}
	if p.CompensatesID != "" && !canRestoreScale(p, sp.d, sp.to) {
		return sp, capability.NotApplied("pool no longer matches approved scale receipt")
	}
	if annotated(sp.d.Metadata, p.EffectKey) {
		return sp, capability.NotApplied("this scaling was already applied")
	}
	if sp.to == sp.cur {
		return sp, capability.NotApplied("the %s pool already has %d replicas", a.pool, sp.cur)
	}
	if step := sp.to - sp.cur; step > sp.pool.MaxStep || -step > sp.pool.MaxStep {
		return sp, capability.NotApplied("scaling %d -> %d exceeds %d replicas per action", sp.cur, sp.to, sp.pool.MaxStep)
	}
	if p.CompensatesID == "" && (sp.cur < max(1, sp.pool.MinReplicas) || sp.cur > sp.pool.MaxReplicas) {
		return sp, capability.NotApplied("current replica count is outside the permitted rollback range")
	}
	if err := a.i.p.checkIngress(ctx, sp.svc.Ingress, sp.to < sp.cur); err != nil {
		return sp, err
	}
	if sp.to > sp.cur {
		if p.CompensatesID == "" && len(sp.svc.DiagnosticSignals) > 0 {
			_, blocked := a.i.readLayers(ctx, sp.svc, time.Now().UTC().Truncate(time.Second))
			if blocked != "" {
				return sp, capability.NotApplied("scale-out needs healthy layer evidence: %s", blocked)
			}
		}
		if p.CompensatesID == "" && len(p.Resources) != 0 {
			if err := a.checkQueue(ctx, sp); err != nil {
				return sp, err
			}
		}
		sp.resources, err = a.scaleOutBudget(ctx, &sp)
		if err == nil && (len(p.Resources) != 0 || p.ResolvedEffectHash != "") && p.ResolvedEffectHash != sp.deviceDigest {
			return sp, capability.NotApplied("GPU inventory changed since approval")
		}
		return sp, err
	}
	if access := a.i.inventory; access != nil && access.mode == inventoryEnforce {
		req, err := a.inventoryRequest(ctx, &sp)
		if err != nil {
			return sp, err
		}
		snap, err := access.reader.Readiness(ctx, req)
		if err != nil {
			return sp, err
		}
		sp.snapshotID, sp.inventoryEpoch, sp.inventoryAt = snap.SnapshotID, snap.OwnerEpoch, snap.AsOf
		sp.deviceDigest = cpkit.MustHash([]string{"scale-in", snap.ScopeHash, strconv.FormatInt(snap.OwnerEpoch, 10)})
		if p.ResolvedEffectHash != "" && p.ResolvedEffectHash != sp.deviceDigest {
			return sp, capability.NotApplied("inventory changed since approval")
		}
	}
	return sp, a.checkQueue(ctx, sp)
}

func (a *servingScale) checkQueue(ctx context.Context, sp scalePlan) error {
	expr, err := sp.svc.expr(a.pool + "_queue")
	if err != nil {
		return capability.NotApplied("%v", err)
	}
	if a.i.p.c == nil {
		return capability.NotApplied("pool metrics source is missing")
	}
	q, err := a.i.p.checkedScalar(ctx, expr, time.Now().UTC().Truncate(time.Second))
	if err != nil || q < 0 {
		return capability.NotApplied("the %s queue cannot be read", a.pool)
	}
	limit := sp.svc.poolQueueLimit(sp.pool)
	if sp.to > sp.cur {
		if q < limit {
			return capability.NotApplied("the %s queue no longer meets the scale-out threshold", a.pool)
		}
		return nil
	}
	if q >= limit/2 {
		return capability.NotApplied("the %s pool has %.0f queued requests; scaling in would breach the SLO", a.pool, q)
	}
	return nil
}

func (a *servingScale) Preflight(ctx context.Context, p action.Plan) (action.PreflightResult, error) {
	sp, err := a.plan(ctx, p)
	if err != nil {
		if len(p.Resources) > 0 && errors.Is(err, quota.ErrExhausted) {
			return action.PreflightResult{}, err
		}
		return refused(err.Error()), nil
	}
	prov := action.PreviewLocalComputed
	if a.i.k.dryRun {
		prov = action.PreviewServerDryRun
	}
	refs := []string{fmt.Sprintf("%s#replicas=%d->%d", sp.pool.Ref, sp.cur, sp.to)}
	if sp.inventoryEpoch > 0 {
		refs = append(refs, fmt.Sprintf("inventory:%s#epoch=%d&as_of=%s&complete=true", sp.snapshotID, sp.inventoryEpoch, sp.inventoryAt.Format(time.RFC3339Nano)))
	}
	return action.PreflightResult{
		Allowed:            true,
		ResolvedEffectHash: sp.deviceDigest,
		Resources:          sp.resources,
		TargetVersion:      strconv.FormatInt(sp.d.Metadata.Generation, 10),
		EvidenceRefs:       refs,
		Preview: &action.ChangePreview{
			Provenance: prov,
			Diffs: []action.FieldDiff{
				{Field: "spec.replicas", Before: strconv.Itoa(sp.cur), After: strconv.Itoa(sp.to)},
			},
			EstimatedImpact:      fmt.Sprintf("scale %s pool replicas %d -> %d within GPU and hourly cost guard", a.pool, sp.cur, sp.to),
			RollbackPrerequisite: "separate approved serving.scale_" + a.pool + " compensation intent after queue safety recheck",
		},
	}, nil
}

func (a *servingScale) Execute(ctx context.Context, p action.Plan, key string) (json.RawMessage, error) {
	sp, err := a.plan(ctx, p)
	if err != nil {
		return nil, capability.BeforeWrite(err)
	}
	needs, err := quota.Demands(sp.resources)
	if err != nil || !slices.Equal(needs, p.Resources) {
		return nil, capability.NotApplied("resource demand differs from approved plan")
	}
	var baseline float64
	if p.CompensatesID == "" {
		baseline, err = a.baseline(ctx, sp)
		if err != nil {
			return nil, capability.BeforeWrite(err)
		}
	}
	receipt := scaleReceipt{IssuedAt: time.Now().Unix(), Baseline: baseline, PodSetHash: sp.podSetHash}
	for _, resource := range sp.resources {
		if resource.Resource == quota.ResourceGPU {
			if time.Since(resource.ObservedAt) > quota.MaxObservationAge {
				return nil, capability.NotApplied("GPU inventory expired before dispatch")
			}
			receipt.ClusterUID, receipt.Device, receipt.PerReplica = resource.Cluster, resource.Device, resource.PerReplica
		}
	}
	if sp.inventoryEpoch > 0 {
		if p.ResolvedEffectHash != sp.deviceDigest {
			return nil, capability.NotApplied("missing or stale inventory approval")
		}
		reader := a.i.inventory.reader
		if err := reader.Store.Check(ctx, reader.ClusterUID, sp.inventoryEpoch, sp.inventoryAt); err != nil {
			return nil, capability.BeforeWrite(err)
		}
	}
	return a.i.k.writeScale(ctx, sp.ns, sp.name, sp.d, sp.to, key, receipt)
}

func (a *servingScale) Inspect(ctx context.Context, p action.Plan) (action.InspectResult, error) {
	if a.i.inventory != nil && p.TenantID != a.i.inventory.reader.TenantID {
		return action.InspectResult{}, action.ErrUnsupported
	}
	if p.TargetUID == "" || p.TargetVersion == "" {
		return action.InspectResult{}, action.ErrUnsupported
	}
	ns, name, err := a.i.k.nsName(p.TargetRef, "deployment")
	if err != nil {
		return action.InspectResult{}, err
	}
	d, err := a.i.k.deployment(ctx, ns, name)
	if err != nil {
		return action.InspectResult{}, err
	}
	if pinned(p, d) == nil && !annotated(d.Metadata, p.EffectKey) {
		return inspectScale(p, d)
	}
	if receipt, ok := liveScaleReceipt(d); !ok || receipt.EffectKey != p.EffectKey {
		return action.InspectResult{}, nil
	} else {
		res, err := inspectScaleReceipt(p, d)
		if err == nil && res.Applied != nil && *res.Applied {
			rollout := a.collectReplicaRollout(ctx, ns, name, receipt)
			if rollout != nil {
				res.Detail, err = json.Marshal(scaleEvidence{Receipt: receipt, Rollout: rollout})
				if err != nil {
					return action.InspectResult{}, err
				}
			}
			for _, demand := range p.Resources {
				if demand.InventoryEpoch == 0 {
					continue
				}
				if rollout == nil || demand.ValidateBindings(p.TargetUID, p.TargetVersion, time.Unix(receipt.IssuedAt, 0), time.Now(), rollout.bindings) != nil {
					pending := false
					res.Ready = &pending
					continue
				}
				res.Bindings = rollout.bindings
			}
		}
		return res, err
	}
}

func (a *servingScale) PlanCompensation(ctx context.Context, rec action.Record) (action.CompensationPlan, error) {
	return a.i.k.planScaleRestore(ctx, rec)
}

// RegisterActions offers the pool scaling actions when a service has
// pools and the Kubernetes client is configured.
func (i *inference) RegisterActions(r capability.ActionRegistry) error {
	if i.k == nil {
		return nil
	}
	for _, name := range []string{"prefill", "decode"} {
		services := make(map[string]InferenceService)
		for ref, svc := range i.byRef {
			if name == "prefill" && svc.Prefill != nil || name == "decode" && svc.Decode != nil {
				services[ref] = svc
			}
		}
		if len(services) == 0 {
			continue
		}
		hash, err := cpkit.Hash(services)
		if err != nil {
			return fmt.Errorf("hash serving configuration: %w", err)
		}
		if i.inventory != nil {
			hash = cpkit.MustHash([]string{hash, i.inventory.mode, i.inventory.reader.ClusterUID})
		}
		if err := r.AddAction(&servingScale{i: i, pool: name, configHash: "-" + hash[7:31]}); err != nil {
			return err
		}
	}
	return nil
}
