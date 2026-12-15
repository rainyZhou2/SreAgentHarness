package sre

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
)

const (
	kubeSentinelAPIGroup   = "kubesentinel.io"
	kubeSentinelAPIVersion = "v1alpha1"
	kubeSentinelManager    = "kubesentinel"

	annoRequestDigest = "sre-harness.io/request-digest"
	annoPolicyVersion = "sre-harness.io/policy-version"
	annoTenant        = "sre-harness.io/tenant"
	annoCluster       = "sre-harness.io/cluster"
	annoWorkID        = "sre-harness.io/work-id"
	annoGeneration    = "sre-harness.io/generation"
	annoActionID      = "sre-harness.io/action-id"
)

// KubeSentinelConfig configures optional delegated execution of Deployment
// scale-out via KubeSentinel's ActionRequest custom resource (§3.4).
//
// When absent, Harness runs completely standalone without any KubeSentinel
// dependency, CRD or endpoint. When configured, listed Deployment targets are
// delegated exclusively to KubeSentinel and closed off to direct deployment.scale
// or serving.scale_* writes so no two writers ever share the replicas field.
type KubeSentinelConfig struct {
	// Cluster names the canonical cluster identity bound in correlation
	// metadata (optional; defaults to kube-system UID when empty).
	Cluster string `json:"cluster,omitempty"`
	// Targets are the Deployment refs ("deployment://<ns>/<name>") whose
	// scale-out is delegated exclusively to KubeSentinel.
	Targets []string `json:"targets"`
	// MaxStep bounds replicas added in one delegated scale-out (default 4).
	MaxStep int `json:"max_step,omitempty"`
	// MaxReplicas bounds target replicas (default: kubernetes.max_replicas).
	MaxReplicas int `json:"max_replicas,omitempty"`
	// WaitTimeout bounds synchronous polling after creating an ActionRequest
	// until KubeSentinel writes a provable receipt (default 15s, max 2m).
	// Creation alone only proves acceptance; if the write is not yet confirmed
	// when WaitTimeout elapses, Execute returns an uncertain dispatch error so
	// Action Runtime transitions to EFFECT_UNKNOWN and reconciles via Inspect.
	WaitTimeout capability.Duration `json:"wait_timeout,omitempty"`
	// PollInterval controls status polling during WaitTimeout (default 500ms).
	PollInterval capability.Duration `json:"poll_interval,omitempty"`
	// DurableApprovalTimeout enables the non-blocking durable external-approval
	// protocol (§3.4): when > 0 and KubeSentinel accepts an ActionRequest in a
	// pending approval phase, Execute releases the worker immediately and
	// Action Runtime polls via Inspect across process restarts and supports
	// Work cancellation (max 24h).
	DurableApprovalTimeout capability.Duration `json:"durable_approval_timeout,omitempty"`
}

var gitOpsAnnotations = []string{
	"argocd.argoproj.io/tracking-id",
	"kustomize.toolkit.fluxcd.io/name",
	"helm.toolkit.fluxcd.io/name",
}

type kubeSentinel struct {
	capability.Base
	cfg     KubeSentinelConfig
	k       *kube
	tenant  string
	targets map[string]bool
	version string
}

func newKubeSentinel(cfg KubeSentinelConfig, k *kubernetes, tenant string) (*kubeSentinel, error) {
	if k == nil {
		return nil, fmt.Errorf("sre: kubesentinel requires the kubernetes section")
	}
	if len(cfg.Targets) == 0 {
		return nil, fmt.Errorf("sre: kubesentinel.targets requires at least one deployment:// ref")
	}
	if cfg.MaxStep < 0 || cfg.MaxReplicas < 0 || cfg.WaitTimeout < 0 || cfg.PollInterval < 0 || cfg.DurableApprovalTimeout < 0 {
		return nil, fmt.Errorf("sre: kubesentinel bounds and timeouts must not be negative")
	}
	if cfg.DurableApprovalTimeout.D() > 24*time.Hour {
		return nil, fmt.Errorf("sre: kubesentinel.durable_approval_timeout must not exceed 24h")
	}
	if cfg.MaxStep == 0 {
		cfg.MaxStep = 4
	}
	if cfg.MaxReplicas == 0 {
		cfg.MaxReplicas = k.cfg.MaxReplicas
	}
	if cfg.WaitTimeout == 0 {
		cfg.WaitTimeout = capability.Duration(15 * time.Second)
	}
	if cfg.WaitTimeout.D() > 2*time.Minute {
		return nil, fmt.Errorf("sre: kubesentinel.wait_timeout must not exceed 2m")
	}
	if cfg.PollInterval == 0 {
		cfg.PollInterval = capability.Duration(500 * time.Millisecond)
	}
	targets := make(map[string]bool, len(cfg.Targets))
	for _, raw := range cfg.Targets {
		ref, err := cpkit.NormalizeRef(raw)
		if err != nil {
			return nil, fmt.Errorf("sre: kubesentinel target %q: %w", raw, err)
		}
		if _, _, err := k.k.nsName(ref, "deployment"); err != nil {
			return nil, fmt.Errorf("sre: kubesentinel target %s: %w", ref, err)
		}
		if targets[ref] {
			return nil, fmt.Errorf("sre: kubesentinel target %s is duplicated", ref)
		}
		targets[ref] = true
	}
	if tenant == "" {
		tenant = "local"
	}
	if k.managedScaleTargets == nil {
		k.managedScaleTargets = map[string]string{}
	}
	for ref := range targets {
		if owner, exists := k.managedScaleTargets[ref]; exists {
			return nil, fmt.Errorf("sre: kubesentinel target %s conflicts with existing scale owner %s", ref, owner)
		}
		// Close off direct deployment.scale writes on delegated targets (§3.4).
		k.managedScaleTargets[ref] = "kubesentinel"
	}
	ver := "1-" + cpkit.MustHash(struct {
		Cluster     string
		Targets     []string
		MaxStep     int
		MaxReplicas int
	}{cfg.Cluster, cfg.Targets, cfg.MaxStep, cfg.MaxReplicas})[7:23]
	return &kubeSentinel{cfg: cfg, k: k.k, tenant: tenant, targets: targets, version: ver}, nil
}

func (s *kubeSentinel) ID() string      { return "kubesentinel" }
func (s *kubeSentinel) Version() string { return "1" }

func (s *kubeSentinel) RegisterActions(r capability.ActionRegistry) error {
	return r.AddAction(&sentinelScaleOut{s: s})
}

type sentinelScaleOut struct{ s *kubeSentinel }

func (e *sentinelScaleOut) Descriptor() action.Descriptor {
	// SupportsRollback/Compensation are explicitly disabled in v1 (§3.4):
	// switching executors or versions invalidates old approvals via ContractHash.
	return action.Descriptor{
		Name:             "kubesentinel.deployment.scale_out",
		Version:          e.s.version,
		ResourceKinds:    []string{"deployment"},
		Risk:             domain.RiskR2,
		Description:      "Delegate a bounded Deployment scale-out to KubeSentinel via ActionRequest, with exclusive field ownership and independent operator verification.",
		InputSchema:      json.RawMessage(`{"type":"object","properties":{"replicas":{"type":"integer","minimum":1}},"required":["replicas"],"additionalProperties":false}`),
		IdempotencyMode:  action.IdemQueryBeforeRetry,
		SupportsDryRun:   true,
		SupportsRollback: false,
		RequiredFacts:    []string{"replicas"},
		VersionFact:      "generation",
		BlastRadius:      "single_deployment",
		Timeout:          e.s.cfg.WaitTimeout.D() + 15*time.Second,
	}
}

type sentinelActionRequest struct {
	APIVersion string               `json:"apiVersion"`
	Kind       string               `json:"kind"`
	Metadata   objMeta              `json:"metadata"`
	Spec       sentinelRequestSpec  `json:"spec"`
	Status     sentinelRequestState `json:"status,omitempty"`
}

type sentinelRequestSpec struct {
	IdempotencyKey string              `json:"idempotencyKey"`
	Action         string              `json:"action"`
	Target         sentinelTargetSpec  `json:"target"`
	Scale          sentinelScaleSpec   `json:"scale"`
	Correlation    sentinelCorrelation `json:"correlation"`
}

type sentinelTargetSpec struct {
	Kind            string `json:"kind"`
	Namespace       string `json:"namespace"`
	Name            string `json:"name"`
	UID             string `json:"uid"`
	Generation      int64  `json:"generation"`
	ResourceVersion string `json:"resourceVersion,omitempty"`
}

type sentinelScaleSpec struct {
	FromReplicas int32 `json:"fromReplicas"`
	ToReplicas   int32 `json:"toReplicas"`
}

type sentinelCorrelation struct {
	Tenant        string `json:"tenant"`
	Cluster       string `json:"cluster"`
	WorkID        string `json:"workId,omitempty"`
	Generation    int    `json:"generation,omitempty"`
	ActionID      string `json:"actionId,omitempty"`
	EffectKey     string `json:"effectKey"`
	PolicyVersion string `json:"policyVersion,omitempty"`
}

type sentinelRequestState struct {
	Phase             string                 `json:"phase"` // Pending | Approved | Applied | Verified | Rejected | Failed
	Reason            string                 `json:"reason,omitempty"`
	Message           string                 `json:"message,omitempty"`
	AppliedGeneration int64                  `json:"appliedGeneration,omitempty"`
	AppliedReplicas   int32                  `json:"appliedReplicas,omitempty"`
	TargetUID         string                 `json:"targetUid,omitempty"`
	Verification      *sentinelVerifyReceipt `json:"verification,omitempty"`
}

type sentinelVerifyReceipt struct {
	Converged bool   `json:"converged"`
	WindowOK  *bool  `json:"windowOk,omitempty"`
	Evidence  string `json:"evidence,omitempty"`
}

type sentinelCheckedPlan struct {
	cluster  string
	ns, name string
	dep      k8sDeployment
	from, to int
	reqName  string
	digest   string
}

func sentinelRequestName(effectKey string) string {
	h := cpkit.HashBytes([]byte(effectKey))
	short := strings.TrimPrefix(h, "sha256:")
	if len(short) > 32 {
		short = short[:32]
	}
	return "harness-" + short
}

func actionRequestCollectionPath(ns string) string {
	return "/apis/" + kubeSentinelAPIGroup + "/" + kubeSentinelAPIVersion + "/namespaces/" + ns + "/actionrequests"
}

func actionRequestItemPath(ns, name string) string {
	return actionRequestCollectionPath(ns) + "/" + name
}

func (e *sentinelScaleOut) clusterID(ctx context.Context) (string, error) {
	if e.s.cfg.Cluster != "" {
		return e.s.cfg.Cluster, nil
	}
	var kubeSys struct {
		Metadata objMeta `json:"metadata"`
	}
	if err := e.s.k.c.Get(ctx, "/api/v1/namespaces/kube-system", nil, &kubeSys); err != nil {
		return "", err
	}
	if kubeSys.Metadata.UID == "" {
		return "", fmt.Errorf("missing kube-system cluster UID")
	}
	return kubeSys.Metadata.UID, nil
}

func (e *sentinelScaleOut) check(ctx context.Context, p action.Plan, key string) (sentinelCheckedPlan, error) {
	var cp sentinelCheckedPlan
	if !e.s.targets[p.TargetRef] {
		return cp, capability.NotApplied("target %s is not delegated to kubesentinel", p.TargetRef)
	}
	if p.CompensatesID != "" {
		return cp, capability.NotApplied("kubesentinel v1 does not delegate compensation or scale-in")
	}
	if p.TargetUID == "" || p.TargetVersion == "" {
		return cp, capability.NotApplied("deployment UID and generation are required")
	}
	var err error
	cp.ns, cp.name, err = e.s.k.nsName(p.TargetRef, "deployment")
	if err != nil {
		return cp, capability.NotApplied("%v", err)
	}
	var args struct {
		Replicas *int `json:"replicas"`
	}
	if err := parseArgs(p, &args); err != nil {
		return cp, err
	}
	if args.Replicas == nil {
		return cp, capability.NotApplied("replicas is required")
	}
	cp.to = *args.Replicas
	if cp.to < 1 || cp.to > e.s.cfg.MaxReplicas {
		return cp, capability.NotApplied("replicas must be within [1, %d]", e.s.cfg.MaxReplicas)
	}
	cp.cluster, err = e.clusterID(ctx)
	if err != nil {
		return cp, err
	}
	cp.dep, err = e.s.k.deployment(ctx, cp.ns, cp.name)
	if err != nil {
		return cp, err
	}
	m := cp.dep.Metadata
	if m.UID == "" || m.Generation < 1 || m.ResourceVersion == "" {
		return cp, capability.NotApplied("deployment did not report UID, generation and resourceVersion")
	}
	if err := pinned(p, cp.dep); err != nil {
		return cp, err
	}
	if cp.dep.Spec.Paused || m.DeletionTimestamp != nil {
		return cp, capability.NotApplied("deployment is paused or terminating")
	}
	if err := e.checkFieldOwnership(ctx, cp.ns, cp.name, cp.dep); err != nil {
		return cp, err
	}
	cp.from = int(cp.dep.replicas())
	if cp.to <= cp.from {
		return cp, capability.NotApplied("kubesentinel.deployment.scale_out only permits scale-out (current %d, requested %d)", cp.from, cp.to)
	}
	if cp.to-cp.from > e.s.cfg.MaxStep {
		return cp, capability.NotApplied("scale-out %d -> %d exceeds max_step %d", cp.from, cp.to, e.s.cfg.MaxStep)
	}
	st := cp.dep.Status
	if st.ObservedGeneration != m.Generation || st.Replicas != cp.dep.replicas() || st.UpdatedReplicas != st.Replicas || st.AvailableReplicas < st.Replicas {
		return cp, capability.NotApplied("previous deployment rollout has not converged")
	}
	effectKey := key
	if effectKey == "" {
		effectKey = p.EffectKey
	}
	cp.reqName = sentinelRequestName(effectKey)
	cp.digest = sentinelDigest(p, cp.cluster, cp.ns, cp.name, m.UID, m.Generation, cp.from, cp.to, effectKey)
	return cp, nil
}

func (e *sentinelScaleOut) checkFieldOwnership(ctx context.Context, ns, name string, dep k8sDeployment) error {
	m := dep.Metadata
	if owner := m.Annotations[replicaOwner]; owner != "" && owner != kubeSentinelManager {
		return capability.NotApplied("deployment replica-owner is %q, want %q", owner, kubeSentinelManager)
	}
	for _, k := range gitOpsAnnotations {
		if strings.TrimSpace(m.Annotations[k]) != "" {
			return capability.NotApplied("deployment is managed by GitOps (%s)", k)
		}
	}
	for _, f := range m.ManagedFields {
		if f.Subresource == "scale" && f.Manager != "" && f.Manager != kubeSentinelManager {
			return capability.NotApplied("external scale field manager %q owns replicas", f.Manager)
		}
	}
	hpas, err := inventory[autoscaler](ctx, e.s.k, "/apis/autoscaling/v2/namespaces/"+ns+"/horizontalpodautoscalers", 4096)
	if err != nil {
		return err
	}
	for _, h := range hpas {
		t := h.Spec.Target
		if t.Kind == "" || t.Name == "" {
			return capability.NotApplied("incomplete autoscaler target")
		}
		if t.Kind == "Deployment" && t.Name == name {
			return capability.NotApplied("deployment is managed by an HPA")
		}
	}
	return nil
}

func sentinelDigest(p action.Plan, cluster, ns, name, uid string, gen int64, from, to int, effectKey string) string {
	return cpkit.MustHash(struct {
		Tenant        string
		Cluster       string
		Namespace     string
		Name          string
		UID           string
		Generation    int64
		From          int
		To            int
		EffectKey     string
		PolicyVersion string
	}{p.TenantID, cluster, ns, name, uid, gen, from, to, effectKey, p.PolicyVersion})
}

func (e *sentinelScaleOut) buildRequest(p action.Plan, cp sentinelCheckedPlan, effectKey string) sentinelActionRequest {
	tenant := p.TenantID
	if tenant == "" {
		tenant = e.s.tenant
	}
	return sentinelActionRequest{
		APIVersion: kubeSentinelAPIGroup + "/" + kubeSentinelAPIVersion,
		Kind:       "ActionRequest",
		Metadata: objMeta{
			Name:      cp.reqName,
			Namespace: cp.ns,
			Annotations: map[string]string{
				effectKeyAnno:     effectKey,
				annoRequestDigest: cp.digest,
				annoPolicyVersion: p.PolicyVersion,
				annoTenant:        tenant,
				annoCluster:       cp.cluster,
				annoWorkID:        p.WorkID,
				annoGeneration:    strconv.Itoa(p.Generation),
				annoActionID:      p.ID,
			},
		},
		Spec: sentinelRequestSpec{
			IdempotencyKey: effectKey,
			Action:         "deployment.scale_out",
			Target: sentinelTargetSpec{
				Kind:            "Deployment",
				Namespace:       cp.ns,
				Name:            cp.name,
				UID:             cp.dep.Metadata.UID,
				Generation:      cp.dep.Metadata.Generation,
				ResourceVersion: cp.dep.Metadata.ResourceVersion,
			},
			Scale: sentinelScaleSpec{
				FromReplicas: int32(cp.from),
				ToReplicas:   int32(cp.to),
			},
			Correlation: sentinelCorrelation{
				Tenant:        tenant,
				Cluster:       cp.cluster,
				WorkID:        p.WorkID,
				Generation:    p.Generation,
				ActionID:      p.ID,
				EffectKey:     effectKey,
				PolicyVersion: p.PolicyVersion,
			},
		},
	}
}

func (e *sentinelScaleOut) Preflight(ctx context.Context, p action.Plan) (action.PreflightResult, error) {
	cp, err := e.check(ctx, p, p.EffectKey)
	if err != nil {
		return refused(err.Error()), nil
	}
	prov := action.PreviewLocalComputed
	if e.s.k.dryRun {
		prov = action.PreviewServerDryRun
	}
	return action.PreflightResult{
		Allowed:       true,
		TargetVersion: strconv.FormatInt(cp.dep.Metadata.Generation, 10),
		EvidenceRefs:  []string{fmt.Sprintf("kubesentinel://%s/%s/%s#replicas=%d->%d", cp.cluster, cp.ns, cp.name, cp.from, cp.to)},
		Preview: &action.ChangePreview{
			Provenance: prov,
			Diffs: []action.FieldDiff{
				{Field: "spec.replicas", Before: strconv.Itoa(cp.from), After: strconv.Itoa(cp.to)},
			},
			EstimatedImpact:      fmt.Sprintf("delegate scale-out %d -> %d via KubeSentinel ActionRequest %s/%s", cp.from, cp.to, cp.ns, cp.reqName),
			RollbackPrerequisite: "manual or KubeSentinel-side scale-in; automatic compensation explicitly disabled in v1",
		},
	}, nil
}

func (e *sentinelScaleOut) Execute(ctx context.Context, p action.Plan, key string) (json.RawMessage, error) {
	if key == "" {
		return nil, capability.NotApplied("effect key is required")
	}
	reqName := sentinelRequestName(key)
	ns, name, err := e.s.k.nsName(p.TargetRef, "deployment")
	if err != nil {
		return nil, capability.NotApplied("%v", err)
	}
	if !e.s.targets[p.TargetRef] {
		return nil, capability.NotApplied("target %s is not delegated to kubesentinel", p.TargetRef)
	}

	// Check whether an ActionRequest with this deterministic name already exists
	// before running fresh preflight (a retry may see already-mutated replicas).
	var existing sentinelActionRequest
	getErr := e.s.k.c.Get(ctx, actionRequestItemPath(ns, reqName), nil, &existing)
	var created sentinelActionRequest
	switch {
	case getErr == nil:
		cluster, cerr := e.clusterID(ctx)
		if cerr != nil {
			return nil, capability.BeforeWrite(cerr)
		}
		var args struct {
			Replicas *int `json:"replicas"`
		}
		if err := parseArgs(p, &args); err != nil || args.Replicas == nil {
			return nil, capability.NotApplied("invalid scale args")
		}
		gen, gerr := strconv.ParseInt(p.TargetVersion, 10, 64)
		if gerr != nil {
			return nil, capability.NotApplied("invalid pinned target generation")
		}
		wantDigest := sentinelDigest(p, cluster, ns, name, p.TargetUID, gen, int(existing.Spec.Scale.FromReplicas), *args.Replicas, key)
		if existing.Metadata.Annotations[annoRequestDigest] != wantDigest || existing.Spec.IdempotencyKey != key {
			return nil, capability.NotApplied("conflicting KubeSentinel ActionRequest %s/%s with different digest", ns, reqName)
		}
		created = existing
	case capability.IsStatus(getErr, http.StatusNotFound):
		cp, err := e.check(ctx, p, key)
		if err != nil {
			return nil, capability.BeforeWrite(err)
		}
		reqObj := e.buildRequest(p, cp, key)
		err = e.s.k.c.Do(ctx, capability.Request{
			Method: http.MethodPost,
			Path:   actionRequestCollectionPath(ns),
			Query:  e.s.k.writeQuery(),
			Body:   reqObj,
		}, &created)
		if err != nil {
			if capability.IsStatus(err, http.StatusConflict) {
				// Race: re-read and verify digest immediately.
				var raced sentinelActionRequest
				if rerr := e.s.k.c.Get(ctx, actionRequestItemPath(ns, reqName), nil, &raced); rerr != nil {
					return nil, rerr
				}
				if raced.Metadata.Annotations[annoRequestDigest] != cp.digest || raced.Spec.IdempotencyKey != key {
					return nil, capability.NotApplied("conflicting KubeSentinel ActionRequest %s/%s with different digest", ns, reqName)
				}
				created = raced
			} else {
				return nil, capability.ActionError(err)
			}
		}
		if e.s.k.dryRun {
			return e.s.k.actionResult(map[string]any{
				"action_request": ns + "/" + reqName,
				"request_digest": cp.digest,
				"from":           cp.from,
				"to":             cp.to,
			})
		}
	default:
		return nil, capability.BeforeWrite(getErr)
	}

	// Creation of ActionRequest only proves acceptance (§3.4). Wait within a
	// bounded window for a provable write outcome; never fall back to direct K8s write.
	return e.awaitOutcome(ctx, p, ns, name, reqName, created)
}

func (e *sentinelScaleOut) awaitOutcome(ctx context.Context, p action.Plan, ns, name, reqName string, initial sentinelActionRequest) (json.RawMessage, error) {
	waitCtx, cancel := context.WithTimeout(ctx, e.s.cfg.WaitTimeout.D())
	defer cancel()
	cur := initial
	for {
		ir, terminal, evalErr := e.evaluateState(waitCtx, p, ns, name, cur)
		if evalErr != nil {
			return nil, evalErr
		}
		if terminal {
			if ir.Applied != nil && *ir.Applied {
				return e.s.k.actionResult(map[string]any{
					"action_request":     ns + "/" + cur.Metadata.Name,
					"action_request_uid": cur.Metadata.UID,
					"phase":              cur.Status.Phase,
					"detail":             ir.Detail,
				})
			}
			if ir.Applied != nil && !*ir.Applied {
				reason := cur.Status.Message
				if reason == "" {
					reason = cur.Status.Reason
				}
				if reason == "" {
					reason = "rejected by KubeSentinel"
				}
				return nil, capability.NotApplied("kubesentinel %s: %s", cur.Status.Phase, reason)
			}
		}
		if !terminal && ir.ExternalPending && e.s.cfg.DurableApprovalTimeout.D() > 0 {
			pollEvery := e.s.cfg.PollInterval.D()
			if pollEvery < 5*time.Second {
				pollEvery = 15 * time.Second
			}
			receipt, _ := json.Marshal(map[string]any{
				"action_request":     ns + "/" + reqName,
				"action_request_uid": cur.Metadata.UID,
				"phase":              cur.Status.Phase,
				"detail":             ir.Detail,
			})
			return nil, &action.ExternalApprovalPendingError{
				Provider:    kubeSentinelManager,
				RequestRef:  ns + "/" + reqName,
				RequestUID:  cur.Metadata.UID,
				Phase:       cur.Status.Phase,
				PollEvery:   pollEvery,
				WaitTimeout: e.s.cfg.DurableApprovalTimeout.D(),
				Receipt:     receipt,
			}
		}
		select {
		case <-waitCtx.Done():
			return nil, fmt.Errorf("kubesentinel ActionRequest %s/%s accepted (uid=%s phase=%s) without confirmed write within %s",
				ns, reqName, cur.Metadata.UID, cur.Status.Phase, e.s.cfg.WaitTimeout.D())
		case <-time.After(e.s.cfg.PollInterval.D()):
		}
		if err := e.s.k.c.Get(waitCtx, actionRequestItemPath(ns, reqName), nil, &cur); err != nil {
			return nil, fmt.Errorf("poll kubesentinel ActionRequest %s/%s: %w", ns, reqName, err)
		}
	}
}

func (e *sentinelScaleOut) evaluateState(ctx context.Context, p action.Plan, ns, name string, ar sentinelActionRequest) (action.InspectResult, bool, error) {
	if ar.Spec.IdempotencyKey != p.EffectKey && p.EffectKey != "" {
		return action.InspectResult{}, true, errors.New("kubesentinel ActionRequest idempotency key mismatch")
	}
	dep, err := e.s.k.deployment(ctx, ns, name)
	if err != nil {
		if capability.IsStatus(err, http.StatusNotFound) {
			// Target recreated or deleted -> uncertain effect.
			detail, _ := json.Marshal(map[string]any{"request_phase": ar.Status.Phase, "target_missing": true})
			return action.InspectResult{Detail: detail}, false, nil
		}
		return action.InspectResult{}, false, err
	}
	sameUID := sameProviderObject(p, dep.Metadata)
	wantReplicas := ar.Spec.Scale.ToReplicas
	replicasMatch := sameUID && dep.replicas() == wantReplicas
	converged := replicasMatch && dep.Status.ObservedGeneration >= dep.Metadata.Generation &&
		dep.Status.Replicas == wantReplicas && dep.Status.UpdatedReplicas == wantReplicas &&
		dep.Status.AvailableReplicas >= wantReplicas

	phase := strings.ToLower(strings.TrimSpace(ar.Status.Phase))
	receiptMatches := (ar.Status.TargetUID == "" || ar.Status.TargetUID == p.TargetUID) &&
		ar.Status.AppliedReplicas == wantReplicas && ar.Metadata.UID != ""

	var windowOK *bool
	var opConverged bool
	var bizEvidence string
	if ar.Status.Verification != nil {
		opConverged = ar.Status.Verification.Converged
		windowOK = ar.Status.Verification.WindowOK
		bizEvidence = ar.Status.Verification.Evidence
	}
	detail, _ := json.Marshal(map[string]any{
		"request_name":        ar.Metadata.Name,
		"request_uid":         ar.Metadata.UID,
		"request_phase":       ar.Status.Phase,
		"request_reason":      ar.Status.Reason,
		"target_uid_matches":  sameUID,
		"resource_applied":    replicasMatch && receiptMatches,
		"resource_converged":  converged,
		"operator_converged":  opConverged,
		"business_window_ok":  windowOK,
		"business_evidence":   bizEvidence,
		"observed_generation": dep.Status.ObservedGeneration,
		"live_replicas":       dep.replicas(),
	})

	switch phase {
	case "rejected", "cancelled", "canceled":
		if sameUID && ar.Status.AppliedGeneration == 0 && dep.replicas() == ar.Spec.Scale.FromReplicas &&
			strconv.FormatInt(dep.Metadata.Generation, 10) == p.TargetVersion {
			applied := false
			return action.InspectResult{Applied: &applied, ExternalPhase: ar.Status.Phase, Detail: detail}, true, nil
		}
		if phase == "rejected" {
			applied := false
			return action.InspectResult{Applied: &applied, ExternalPhase: ar.Status.Phase, Detail: detail}, true, nil
		}
		return action.InspectResult{ExternalPhase: ar.Status.Phase, Detail: detail}, true, nil
	case "failed":
		// Failed before applying any replica change vs failed mid-flight.
		if sameUID && ar.Status.AppliedGeneration == 0 && dep.replicas() == ar.Spec.Scale.FromReplicas &&
			strconv.FormatInt(dep.Metadata.Generation, 10) == p.TargetVersion {
			applied := false
			return action.InspectResult{Applied: &applied, ExternalPhase: ar.Status.Phase, Detail: detail}, true, nil
		}
		return action.InspectResult{ExternalPhase: ar.Status.Phase, Detail: detail}, true, nil
	case "applied", "verified":
		// Identical replica count alone is insufficient (§3.4): require the
		// correlated ActionRequest receipt + matching target UID + live replicas.
		if !sameUID || !replicasMatch || !receiptMatches {
			return action.InspectResult{ExternalPhase: ar.Status.Phase, Detail: detail}, false, nil
		}
		applied := true
		ready := converged && (ar.Status.Verification == nil || ar.Status.Verification.Converged)
		if windowOK != nil && !*windowOK {
			ready = false
		}
		return action.InspectResult{Applied: &applied, Ready: &ready, ExternalPhase: ar.Status.Phase, Detail: detail}, true, nil
	default: // "", "pending", "awaitingapproval", "approved"
		return action.InspectResult{ExternalPending: true, ExternalPhase: ar.Status.Phase, Detail: detail}, false, nil
	}
}

func (e *sentinelScaleOut) Inspect(ctx context.Context, p action.Plan) (action.InspectResult, error) {
	if p.TargetUID == "" || p.TargetVersion == "" || p.EffectKey == "" {
		return action.InspectResult{}, action.ErrUnsupported
	}
	ns, name, err := e.s.k.nsName(p.TargetRef, "deployment")
	if err != nil {
		return action.InspectResult{}, err
	}
	reqName := sentinelRequestName(p.EffectKey)
	var ar sentinelActionRequest
	if err := e.s.k.c.Get(ctx, actionRequestItemPath(ns, reqName), nil, &ar); err != nil {
		if capability.IsStatus(err, http.StatusNotFound) {
			// ActionRequest never reached the API server; double-check the
			// live Deployment was not recreated or changed under our feet.
			dep, derr := e.s.k.deployment(ctx, ns, name)
			if derr != nil {
				return action.InspectResult{}, derr
			}
			if !sameProviderObject(p, dep.Metadata) {
				return action.InspectResult{}, nil
			}
			// Even if dep.replicas() happens to match, without our correlated
			// ActionRequest we cannot attribute it and report Applied=false
			// only when generation is still pinned; otherwise unknown.
			if strconv.FormatInt(dep.Metadata.Generation, 10) == p.TargetVersion {
				applied := false
				detail, _ := json.Marshal(map[string]any{"request_found": false, "target_unchanged": true})
				return action.InspectResult{Applied: &applied, Detail: detail}, nil
			}
			detail, _ := json.Marshal(map[string]any{"request_found": false, "target_drifted": true})
			return action.InspectResult{Detail: detail}, nil
		}
		return action.InspectResult{}, err
	}
	cluster, err := e.clusterID(ctx)
	if err != nil {
		return action.InspectResult{}, err
	}
	var args struct {
		Replicas *int `json:"replicas"`
	}
	if err := parseArgs(p, &args); err != nil || args.Replicas == nil {
		return action.InspectResult{}, err
	}
	gen, err := strconv.ParseInt(p.TargetVersion, 10, 64)
	if err != nil {
		return action.InspectResult{}, err
	}
	wantDigest := sentinelDigest(p, cluster, ns, name, p.TargetUID, gen, int(ar.Spec.Scale.FromReplicas), *args.Replicas, p.EffectKey)
	if ar.Metadata.Annotations[annoRequestDigest] != wantDigest {
		detail, _ := json.Marshal(map[string]any{"digest_mismatch": true, "request_name": reqName})
		return action.InspectResult{Detail: detail}, nil
	}
	ir, _, err := e.evaluateState(ctx, p, ns, name, ar)
	return ir, err
}

func (e *sentinelScaleOut) CancelExternal(ctx context.Context, p action.Plan, _ action.ExternalApprovalWait, reason string) (action.InspectResult, error) {
	if p.TargetUID == "" || p.TargetVersion == "" || p.EffectKey == "" {
		return action.InspectResult{}, action.ErrUnsupported
	}
	ns, name, err := e.s.k.nsName(p.TargetRef, "deployment")
	if err != nil {
		return action.InspectResult{}, err
	}
	reqName := sentinelRequestName(p.EffectKey)
	var ar sentinelActionRequest
	if err := e.s.k.c.Get(ctx, actionRequestItemPath(ns, reqName), nil, &ar); err == nil {
		phase := strings.ToLower(strings.TrimSpace(ar.Status.Phase))
		if phase == "applied" || phase == "verified" {
			ir, _, evalErr := e.evaluateState(ctx, p, ns, name, ar)
			return ir, evalErr
		}
		delErr := e.s.k.c.Do(ctx, capability.Request{
			Method: http.MethodDelete,
			Path:   actionRequestItemPath(ns, reqName),
			Query:  e.s.k.writeQuery(),
		}, nil)
		if delErr != nil && !capability.IsStatus(delErr, http.StatusNotFound) {
			return action.InspectResult{}, delErr
		}
	} else if !capability.IsStatus(err, http.StatusNotFound) {
		return action.InspectResult{}, err
	}

	dep, derr := e.s.k.deployment(ctx, ns, name)
	if derr != nil {
		return action.InspectResult{}, derr
	}
	if sameProviderObject(p, dep.Metadata) && strconv.FormatInt(dep.Metadata.Generation, 10) == p.TargetVersion {
		applied := false
		detail, _ := json.Marshal(map[string]any{
			"cancelled_request": ns + "/" + reqName,
			"reason":            reason,
			"target_unchanged":  true,
		})
		return action.InspectResult{Applied: &applied, ExternalPhase: "Cancelled", Detail: detail}, nil
	}
	return e.Inspect(ctx, p)
}
