package sre

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"

	"go-sre-harness/internal/action"
)

const scaleReceiptAnnotation = "sre-harness.io/scale-receipt"

type scaleReceipt struct {
	PodSetHash      string  `json:"pod_set_hash,omitempty"`
	ClusterUID      string  `json:"cluster_uid,omitempty"`
	Device          string  `json:"device,omitempty"`
	PerReplica      int64   `json:"per_replica,omitempty"`
	Baseline        float64 `json:"baseline_ttft_seconds,omitempty"`
	IssuedAt        int64   `json:"issued_at,omitempty"`
	EffectKey       string  `json:"effect_key"`
	UID             string  `json:"uid"`
	Generation      int64   `json:"generation"`
	ResourceVersion string  `json:"resource_version"`
	Before          int     `json:"before"`
	After           int     `json:"after"`
}

type scaleEvidence struct {
	Receipt scaleReceipt          `json:"scale_receipt"`
	Rollout *ReplicaRolloutReport `json:"replica_rollout,omitempty"`
}

func liveScaleReceipt(d k8sDeployment) (scaleReceipt, bool) {
	var receipt scaleReceipt
	err := json.Unmarshal([]byte(d.Metadata.Annotations[scaleReceiptAnnotation]), &receipt)
	return receipt, err == nil && receipt.matches(d)
}

func (r scaleReceipt) matches(d k8sDeployment) bool {
	return r.UID != "" && r.ResourceVersion != "" && r.Generation > 0 && r.Before != r.After &&
		r.UID == d.Metadata.UID && r.Generation+1 == d.Metadata.Generation &&
		r.After == int(d.replicas()) && annotated(d.Metadata, r.EffectKey)
}

func canRestoreScale(p action.Plan, d k8sDeployment, want int) bool {
	receipt, ok := liveScaleReceipt(d)
	return ok && receipt.EffectKey == p.RestoreEffectKey && receipt.Before == want
}

func (s *k8sScale) PlanCompensation(ctx context.Context, rec action.Record) (action.CompensationPlan, error) {
	return s.c.k.planScaleRestore(ctx, rec)
}
func (k *kube) planScaleRestore(ctx context.Context, rec action.Record) (action.CompensationPlan, error) {
	var evidence scaleEvidence
	if len(rec.Result) > 0 {
		_ = json.Unmarshal(rec.Result, &evidence)
	}
	if evidence.Receipt.EffectKey == "" && rec.Inspect != nil {
		_ = json.Unmarshal(rec.Inspect.Detail, &evidence)
	}
	var args struct{ Replicas int }
	if err := parseArgs(rec.Plan, &args); err != nil {
		return action.CompensationPlan{}, err
	}
	ns, name, err := k.nsName(rec.TargetRef, "deployment")
	if err != nil {
		return action.CompensationPlan{}, err
	}
	d, err := k.deployment(ctx, ns, name)
	if err != nil {
		return action.CompensationPlan{}, err
	}
	live, ok := liveScaleReceipt(d)
	receipt := evidence.Receipt
	if receipt.EffectKey == "" && rec.TargetUID != "" && rec.TargetVersion != "" &&
		rec.Inspect != nil && rec.Inspect.Applied != nil && *rec.Inspect.Applied {
		receipt = live
	}
	if receipt.EffectKey != rec.EffectKey || receipt.UID == "" || receipt.Before < 1 || receipt.After != args.Replicas ||
		(rec.TargetUID != "" && receipt.UID != rec.TargetUID) ||
		(rec.TargetVersion != "" && rec.TargetVersion != strconv.FormatInt(receipt.Generation, 10)) {
		return action.CompensationPlan{}, fmt.Errorf("%w: no reversible scale receipt for this action", action.ErrPrecondition)
	}
	if !ok || live != receipt {
		return action.CompensationPlan{}, fmt.Errorf("%w: deployment changed after the scale", action.ErrPrecondition)
	}
	args.Replicas = receipt.Before
	raw, err := json.Marshal(struct {
		Replicas int `json:"replicas"`
	}{args.Replicas})
	if err != nil {
		return action.CompensationPlan{}, err
	}
	return action.CompensationPlan{Args: raw, TargetUID: receipt.UID, TargetVersion: strconv.FormatInt(d.Metadata.Generation, 10)}, nil
}
