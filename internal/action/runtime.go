package action

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/governance"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/policy"
	"go-sre-harness/internal/quota"
	"go-sre-harness/internal/security"
	"go-sre-harness/internal/tools"
	"go-sre-harness/internal/world"
)

// Registry holds executors by name.
type Registry struct {
	mu   sync.RWMutex
	byID map[string]Executor
}

// NewRegistry returns an empty registry.
func NewRegistry() *Registry { return &Registry{byID: map[string]Executor{}} }

// Register adds an executor; a duplicate name is an error.
func (r *Registry) Register(e Executor) error {
	d := e.Descriptor()
	if d.Name == "" || len(d.ResourceKinds) == 0 {
		return fmt.Errorf("action descriptor %q needs a name and resource kinds", d.Name)
	}
	switch d.IdempotencyMode {
	case IdemNative, IdemQueryBeforeRetry, IdemNone:
	default:
		return fmt.Errorf("action %s: unknown idempotency mode %q", d.Name, d.IdempotencyMode)
	}
	if d.Risk == "" {
		return fmt.Errorf("action %s: risk class is required", d.Name)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, dup := r.byID[d.Name]; dup {
		return fmt.Errorf("action %q is registered twice", d.Name)
	}
	r.byID[d.Name] = e
	return nil
}

// Lookup returns an executor.
func (r *Registry) Lookup(name string) (Executor, bool) {
	if r == nil {
		return nil, false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	e, ok := r.byID[name]
	return e, ok
}

// Descriptors lists registered actions sorted by name.
func (r *Registry) Descriptors() []Descriptor {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Descriptor, 0, len(r.byID))
	for _, e := range r.byID {
		out = append(out, e.Descriptor())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// Runtime drives actions through their lifecycle.
type Runtime struct {
	Store        Store
	Registry     *Registry
	Security     security.Authorizer
	SecurityTier governance.Tier
	// Policy is the guarded policy gate (framework floor always applies).
	Policy policy.Gate
	World  *world.Service
	// Outcomes verifies effects.
	Outcomes *outcome.Evaluator
	// RequireEffectVerification requires a positive outcome or independent inspection.
	RequireEffectVerification bool
	Clock                     cpkit.Clock
	Log                       *slog.Logger
	// ApprovalTTL is how long a plan (and its approval) is valid (default 30m).
	ApprovalTTL time.Duration
	// FreshFor is the default max age of required facts (default 5m).
	FreshFor time.Duration
	// RequireKnownTarget rejects targets the World does not know.
	RequireKnownTarget bool
	// RequireDistinctApprover forbids the Work owner to approve its actions.
	RequireDistinctApprover bool
	// LockTTL bounds the target lock of a dispatched action (default 1h);
	// it is released when the action settles.
	LockTTL time.Duration
	// Effects, when set, is the kernel effect ledger: an action does not
	// dispatch while an agent tool call on its target is unresolved.
	Effects EffectLedger
	// Observer receives metric signals (optional).
	Observer Observer

	// Identity resolves a target ref to its stable identity and aliases
	// (design §7.2). With it, the target lock, the kernel-effect check and
	// the intent hash follow the resource, not the name it was called by.
	Identity IdentityResolver
	// Quality refuses plans whose required facts come from a collector that
	// stopped reporting, or on which sources disagree without an authority.
	Quality FactQuality
	// DryRun is rollout stage G3: plans are preflighted, approved and
	// checked for dispatch, but nothing is sent.
	DryRun bool
	// Allowed, when non-empty, lists the only actions that may be proposed or dispatched
	// (rollout stage G4); Scope the only resources they may target.
	Allowed []string
	Scope   []string
	// Preauthorized are actions a Work with production_writes=preauthorized
	// may run without a per-action approval (rollout stage G5). Only
	// idempotent or inspectable actions inside Scope qualify, and never
	// where the policy denies.
	Preauthorized []string
	Reviewed      []string
	Recommend     func(context.Context, Plan) (*Recommendation, error)
	// BreakGlassTTL bounds an emergency release (default 15m).
	BreakGlassTTL time.Duration
}

func (rt *Runtime) now() time.Time { return rt.Clock.Now() }

func (rt *Runtime) recommend(ctx context.Context, p Plan) (*Recommendation, error) {
	if rt.Recommend == nil || p.RunID == "" || p.StageID == "" || !slices.Contains(rt.Allowed, p.ActionName) || !slices.Contains(rt.Scope, p.TargetRef) {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return rt.Recommend(ctx, p)
}

func (rt *Runtime) log() *slog.Logger {
	if rt.Log != nil {
		return rt.Log
	}
	return slog.Default()
}

// ProposeRequest asks for a new action plan.
type ProposeRequest struct {
	TenantID   string
	WorkID     string
	RunID      string
	StageID    string
	Generation int
	Name       string
	Target     string
	Args       json.RawMessage
	Effect     *outcome.Spec
	// ProposedBy is the Work owner actor (or the system actor).
	ProposedBy string
	// WritesMode is the Work constraint (approval_required|forbidden|preauthorized).
	WritesMode string
	// AllowedTargets restricts targets (the Work subjects); empty = any.
	AllowedTargets []string
	FreshFor       time.Duration
	CompensatesID  string

	compensation     *CompensationPlan
	restoreEffectKey string
}

// Limits.
const MaxArgsBytes = 64 << 10

// Propose builds, preflights and persists a plan. The returned record is
// REJECTED, WAITING_APPROVAL or READY. Proposing the same plan twice returns
// the existing record.
func (rt *Runtime) Propose(ctx context.Context, req ProposeRequest) (out Record, err error) {
	ctx, sp := span(ctx, "action.preflight", attribute.String("work_id", req.WorkID), attribute.String("action.name", req.Name))
	defer func() { endSpan(sp, &out, &err) }()
	if req.CompensatesID != "" && req.compensation == nil {
		return Record{}, fmt.Errorf("%w: compensation requires provider evidence", ErrPrecondition)
	}
	exec, ok := rt.Registry.Lookup(req.Name)
	if !ok {
		return Record{}, fmt.Errorf("%w: unknown action %q", ErrNotApplied, req.Name)
	}
	desc := exec.Descriptor()
	if len(rt.Allowed) > 0 && !slices.Contains(rt.Allowed, desc.Name) {
		rt.obs().Denied("allowlist")
		return Record{}, fmt.Errorf("%w: action %q is not enabled at this rollout stage", ErrNotApplied, desc.Name)
	}
	now := rt.now()
	ttl := rt.ApprovalTTL
	if ttl <= 0 {
		ttl = 30 * time.Minute
	}
	p := Plan{ID: cpkit.NewID(), TenantID: req.TenantID, WorkID: req.WorkID, RunID: req.RunID, StageID: req.StageID,
		Generation: req.Generation, ActorScope: "work:" + req.WorkID, ActionName: desc.Name, ActionVersion: desc.Version,
		Risk: desc.Risk, BlastRadius: desc.BlastRadius, Effect: req.Effect, CompensatesID: req.CompensatesID,
		ProposedBy: req.ProposedBy, CreatedAt: now, ExpiresAt: now.Add(ttl).Truncate(time.Second),
		DescriptorHash: desc.ContractHash()}
	var reasons []string
	target, err := cpkit.NormalizeRef(req.Target)
	if err != nil {
		return Record{}, fmt.Errorf("%w: target: %v", ErrNotApplied, err)
	}
	p.TargetRef = target
	if !slices.Contains(desc.ResourceKinds, cpkit.RefScheme(target)) {
		reasons = append(reasons, fmt.Sprintf("action %s cannot target %s resources", desc.Name, cpkit.RefScheme(target)))
	}
	if !rt.allowsTarget(target) {
		reasons = append(reasons, "target is outside the resources enabled at this rollout stage")
	}
	var id ResourceIdentity
	if rt.Identity != nil {
		if id, _, _, err = rt.identity(ctx, req.TenantID, target); err != nil {
			if !errors.Is(err, ErrAmbiguousTarget) {
				return Record{}, err
			}
			reasons = append(reasons, err.Error())
		} else {
			p.TargetIdentity, p.TargetUID = id.Digest(), id.UID
		}
	}
	if len(req.AllowedTargets) > 0 {
		in := false
		for _, a := range req.AllowedTargets {
			if cpkit.RefMatches(a, target) || (id.Ref != "" && cpkit.RefMatches(a, id.Ref)) {
				in = true
			}
		}
		if !in {
			reasons = append(reasons, "target is outside the Work subjects")
		}
	}
	args := req.Args
	if len(args) == 0 {
		args = json.RawMessage(`{}`)
	}
	if len(args) > MaxArgsBytes || !json.Valid(args) || args[0] != '{' {
		return Record{}, fmt.Errorf("%w: args must be a JSON object up to %d bytes", ErrNotApplied, MaxArgsBytes)
	}
	canon, _ := cpkit.CanonicalJSON(args)
	p.Args = canon
	if req.Effect != nil {
		e := *req.Effect
		if err := e.Normalize(); err != nil {
			return Record{}, err
		}
		p.Effect = &e
	}

	// Policy: the descriptor risk and the guarded gate decide; Work
	// constraints may only tighten.
	d := rt.evaluatePolicy(ctx, desc, p, now)
	if rt.Security != nil && desc.Risk.HasSideEffects() && len(reasons) == 0 && d.Verdict != policy.Deny {
		scope := id.Ref
		if scope == "" {
			scope = target
		}
		if !rt.allowsTarget(scope) {
			reasons = append(reasons, "resolved target is outside the resources enabled at this rollout stage")
		}
		decision, err := rt.authorize(ctx, p, scope, now)
		if err != nil {
			return Record{}, err
		}
		switch decision.Effect {
		case security.Allow:
		case security.RequireApproval:
			d.Verdict = policy.RequireApproval
			d.RequiredApprovals = max(d.RequiredApprovals, decision.RequiredApprovals)
		default:
			d.Verdict, d.Reason = policy.Deny, "action authorization denied"
		}
		if rt.productionSecurity() && id.UID == "" && !rt.DryRun {
			reasons = append(reasons, "production target has no stable provider identity")
		}
		if rt.productionSecurity() {
			d.RequiredApprovals = max(d.RequiredApprovals, 1)
			if d.Verdict == policy.Allow {
				d.Verdict = policy.RequireApproval
			}
		}
	}
	p.PolicyVersion, p.PolicyVerdict, p.PolicyReason, p.Approvals = d.PolicyVersion, string(d.Verdict), d.Reason, d.RequiredApprovals
	if d.Risk != "" {
		p.Risk = d.Risk
	}
	if d.Verdict == policy.Deny {
		reasons = append(reasons, "policy: "+d.Reason)
	}
	if req.WritesMode == "forbidden" && p.Risk.HasSideEffects() {
		reasons = append(reasons, "the Work forbids production writes")
	}
	if req.compensation != nil {
		p.Approvals = max(p.Approvals, 1)
		if d.Verdict != policy.Deny {
			p.PolicyVerdict = string(policy.RequireApproval)
		}
		p.RestoreEffectKey = req.restoreEffectKey
	}
	if d.Verdict == policy.RequireApproval && p.Approvals < 1 {
		p.Approvals = 1
	}

	// World: identity, required facts, freshness, target version.
	pf := PreflightResult{CheckedAt: now}
	fresh := req.FreshFor
	if fresh <= 0 {
		fresh = rt.FreshFor
	}
	if fresh <= 0 {
		fresh = 5 * time.Minute
	}
	if rt.World != nil {
		if rt.RequireKnownTarget {
			res, err := rt.World.Resolve(ctx, req.TenantID, target)
			if err != nil {
				return Record{}, err
			}
			if !res.Unique() {
				reasons = append(reasons, "target identity is not uniquely resolved")
			}
		}
		required := append([]string(nil), desc.RequiredFacts...)
		if desc.VersionFact != "" && !slices.Contains(required, desc.VersionFact) {
			required = append(required, desc.VersionFact)
		}
		snap, err := rt.World.Snapshot(ctx, world.SnapshotRequest{TenantID: req.TenantID, Subjects: []string{target},
			Required: required, MaxAge: fresh, Persist: true})
		if err != nil {
			return Record{}, err
		}
		p.SnapshotID, p.SnapshotDigest = snap.ID, snap.Digest
		pf.SnapshotID, pf.SnapshotDigest = snap.ID, snap.Digest
		reasons = append(reasons, freshnessProblems(&snap, target, required)...)
		reasons = append(reasons, rt.qualityProblems(ctx, req.TenantID, target, required, &snap)...)
		if desc.VersionFact != "" {
			if f, ok, conflict := snap.Value(target, desc.VersionFact); ok {
				p.TargetVersion = f.Value
				if conflict && rt.Quality == nil {
					reasons = append(reasons, "sources disagree on "+desc.VersionFact)
				}
			}
		}
	} else if len(desc.RequiredFacts) > 0 || desc.VersionFact != "" {
		reasons = append(reasons, "world state is unavailable; required facts cannot be checked")
	}
	if pin := req.compensation; pin != nil {
		if (p.TargetUID != "" && p.TargetUID != pin.TargetUID) ||
			(p.TargetVersion != "" && p.TargetVersion != pin.TargetVersion) {
			reasons = append(reasons, "compensation target differs from the applied action")
		}
		p.TargetUID, p.TargetVersion = pin.TargetUID, pin.TargetVersion
	}
	pf.TargetVersion = p.TargetVersion
	p.Seal()

	// Executor preflight (read-only).
	if len(reasons) == 0 {
		cctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		xp, err := exec.Preflight(cctx, p)
		cancel()
		switch {
		case err != nil:
			reasons = append(reasons, "preflight failed: "+cpkit.Truncate(err.Error(), 300))
		case !xp.Allowed:
			pf.InvalidArguments = xp.InvalidArguments
			reasons = append(reasons, xp.Reasons...)
			if len(xp.Reasons) == 0 {
				reasons = append(reasons, "preflight refused")
			}
		default:
			pf.EvidenceRefs = xp.EvidenceRefs
			pf.Preview = xp.Preview
			if xp.ResolvedEffectHash != "" {
				p.ResolvedEffectHash, pf.ResolvedEffectHash = xp.ResolvedEffectHash, xp.ResolvedEffectHash
				p.Seal()
			}
			if len(xp.Resources) > 0 {
				p.Resources, err = quota.Demands(xp.Resources)
				if err != nil {
					reasons = append(reasons, err.Error())
				} else {
					pf.Resources = xp.Resources
					p.Seal()
				}
			}
			if xp.TargetVersion != "" {
				switch {
				case p.TargetVersion == "":
					p.TargetVersion, pf.TargetVersion = xp.TargetVersion, xp.TargetVersion
					p.Seal()
				case p.TargetVersion != xp.TargetVersion:
					reasons = append(reasons, "preflight target version differs from the observed state")
				}
			}
		}
	}
	pf.Allowed = len(reasons) == 0
	pf.Reasons = reasons
	if req.compensation != nil && !pf.Allowed {
		return Record{}, fmt.Errorf("%w: %s", ErrPrecondition, strings.Join(reasons, "; "))
	}
	rec := Record{Plan: p, State: StateProposed, Version: 1, Preflight: &pf, UpdatedAt: now, LockRef: id.Ref}
	switch {
	case !pf.Allowed:
		rec.State, rec.Reason = StateRejected, strings.Join(reasons, "; ")
	case d.Verdict == policy.Allow && p.Approvals == 0 && !slices.Contains(rt.Reviewed, p.ActionName):
		rec.State = StateReady
	case req.compensation == nil && rt.preauthorized(req, desc, d):
		// Strict pre-authorization (INV-03): the operator listed this
		// action for this scope ahead of time. It is recorded like an
		// approval, bound to this plan's intent hash.
		var recommendation *Recommendation
		if slices.Contains(rt.Reviewed, p.ActionName) {
			recommendation, err = rt.recommend(ctx, p)
			if err != nil {
				return Record{}, err
			}
			if recommendation == nil {
				rec.State, rec.Reason = StateWaitingApproval, "insufficient reviewed recoveries for this plan"
				break
			}
		}
		rec.State, rec.Reason = StateReady, "pre-authorized by operator policy"
		rec.ApprovalLog = append(rec.ApprovalLog, Approval{Recommendation: recommendation, ApproverID: "preauthorization:" + desc.Name, Decision: "preauthorized",
			IntentHash: p.IntentHash, Comment: "production_writes=preauthorized within the configured scope", At: now})
	default:
		rec.State = StateWaitingApproval
	}
	out, created, err := rt.Store.CreateAction(ctx, rec)
	if err == nil && created {
		switch out.State {
		case StateRejected:
			rt.obs().Preflight("rejected")
			rt.obs().Denied("preflight")
		case StateReady:
			rt.obs().Preflight("ready")
		default:
			rt.obs().Preflight("approval")
		}
		rt.log().Info("action proposed", "tenant", out.TenantID, "work_id", out.WorkID, "action_id", out.ID,
			"action", out.ActionName, "target", out.TargetRef, "state", out.State)
	}
	return out, err
}

// preauthorized reports whether a plan may skip the per-action approval:
// the Work asked for it, the operator listed the action, a resource scope
// is configured (and already matched), the downstream is idempotent or
// inspectable, and the policy does not deny. R3 never qualifies.
func (rt *Runtime) preauthorized(req ProposeRequest, desc Descriptor, d policy.Decision) bool {
	return req.WritesMode == "preauthorized" && slices.Contains(rt.Preauthorized, desc.Name) && len(rt.Scope) > 0 &&
		desc.IdempotencyMode != IdemNone && desc.IdempotencyMode != "" && d.Verdict != policy.Deny &&
		desc.Risk != domain.RiskR3 && d.Risk != domain.RiskR3 && d.RequiredApprovals <= 1
}

// qualityProblems asks the fact-quality policy (collector health, source
// authority) about the facts a plan relies on.
func (rt *Runtime) qualityProblems(ctx context.Context, tenantID, target string, required []string, snap *world.Snapshot) []string {
	if rt.Quality == nil || len(required) == 0 {
		return nil
	}
	probs := rt.Quality.Problems(ctx, tenantID, target, required, snap)
	for _, p := range probs {
		switch {
		case strings.Contains(p, "conflict"):
			rt.obs().CollectorStale("conflict")
		case strings.Contains(p, "failing"):
			rt.obs().CollectorStale("failing")
		default:
			rt.obs().CollectorStale("stale")
		}
	}
	return probs
}

func freshnessProblems(s *world.Snapshot, target string, required []string) []string {
	var out []string
	for _, m := range s.Missing {
		out = append(out, "required fact missing: "+strings.TrimPrefix(m, target+"|"))
	}
	for _, p := range required {
		if f, ok, _ := s.Value(target, p); ok && s.IsStale(f.ID) {
			out = append(out, "required fact is stale: "+p)
		}
	}
	return out
}

func toolDescriptor(d Descriptor) tools.Descriptor {
	return tools.Descriptor{Name: "action:" + d.Name, Version: d.Version, Risk: d.Risk, TargetArg: "target",
		Description: d.Description, Trust: "T2", Source: "action"}
}

// Decide records an approval decision. intentHash must equal the plan's
// IntentHash: an approver approves exactly what they saw.
func (rt *Runtime) Decide(ctx context.Context, tenantID, actionID, approver, decision, intentHash, comment, workOwner string) (Record, error) {
	rec, err := rt.Store.GetAction(ctx, tenantID, actionID)
	if err != nil {
		return Record{}, err
	}
	return rt.decide(ctx, rec, approver, decision, intentHash, comment, workOwner, rt.Store.UpdateAction)
}

type ReviewStore interface {
	UpdateReviewedAction(context.Context, Record, int64, int64) (Record, error)
}

type ReviewedDecision struct {
	TrialFailure                                                     *TrialFailure
	ActionVersion, WorkVersion                                       int64
	Approver, Decision, IntentHash, Comment, WorkOwner, ReviewDigest string
}

func (rt *Runtime) DecideReviewed(ctx context.Context, tenant, id string, vote ReviewedDecision) (Record, error) {
	store, ok := rt.Store.(ReviewStore)
	if !ok {
		return Record{}, ErrInvalidState
	}
	rec, err := rt.Store.GetAction(ctx, tenant, id)
	if err != nil {
		return Record{}, err
	}
	if vote.TrialFailure != nil && vote.Decision != "reject" {
		return Record{}, ErrInvalidState
	}
	if rec.Version != vote.ActionVersion || vote.WorkVersion < 1 || vote.ReviewDigest == "" {
		return Record{}, ErrVersionConflict
	}
	return rt.decide(ctx, rec, vote.Approver, vote.Decision, vote.IntentHash, vote.Comment, vote.WorkOwner, func(ctx context.Context, r Record, v int64) (Record, error) {
		if len(r.ApprovalLog) > len(rec.ApprovalLog) {
			last := &r.ApprovalLog[len(r.ApprovalLog)-1]
			last.ReviewDigest = vote.ReviewDigest
			if vote.TrialFailure != nil {
				failure := *vote.TrialFailure
				last.TrialFailure = &failure
			}
		}
		return store.UpdateReviewedAction(ctx, r, v, vote.WorkVersion)
	})
}

func (rt *Runtime) decide(ctx context.Context, rec Record, approver, decision, intentHash, comment, workOwner string, commit func(context.Context, Record, int64) (Record, error)) (Record, error) {
	if rec.State != StateWaitingApproval {
		return rec, errState(rec, StateWaitingApproval)
	}
	if intentHash != rec.IntentHash {
		return rec, fmt.Errorf("%w: intent hash does not match the current plan", ErrApprovalMismatch)
	}
	now := rt.now()
	if decision != "approve" && decision != "reject" {
		return rec, fmt.Errorf("%w: decision must be approve or reject", ErrApprovalMismatch)
	}
	if decision == "approve" && ((rt.RequireDistinctApprover && approver == workOwner) ||
		(rec.CompensatesID != "" && (approver == rec.ProposedBy || approver == workOwner))) {
		return rec, fmt.Errorf("%w: the Work owner cannot approve its own action", ErrApprovalMismatch)
	}
	for _, a := range rec.ApprovalLog {
		if a.ApproverID == approver && a.IntentHash == rec.IntentHash {
			return rec, nil // idempotent: one vote per approver
		}
	}
	prev := rec.Version
	if !now.Before(rec.ExpiresAt) {
		rec.State, rec.Reason = StateRejected, "approval window expired"
		rec.UpdatedAt = now
		return commit(ctx, rec, prev)
	}
	rec.ApprovalLog = append(rec.ApprovalLog, Approval{ApproverID: approver, Decision: decision,
		IntentHash: intentHash, Comment: cpkit.Truncate(comment, 1000), At: now})
	if decision == "reject" {
		rec.State, rec.Reason = StateRejected, "rejected by "+approver
	} else {
		n := 0
		for _, a := range rec.ApprovalLog {
			if a.Decision == "approve" && a.IntentHash == rec.IntentHash {
				n++
			}
		}
		if n >= max(rec.Approvals, 1) {
			rec.State = StateReady
		}
	}
	rec.UpdatedAt = now
	out, err := commit(ctx, rec, prev)
	if err == nil && out.State != StateWaitingApproval {
		rt.obs().ApprovalLag(decision, now.Sub(rec.CreatedAt))
	}
	return out, err
}

// MinJustification is the shortest break-glass justification accepted.
const MinJustification = 20

// BreakGlass releases a WAITING_APPROVAL action on the authority of one
// emergency approver (§19.4). It is bound to the intent hash like any
// approval, cannot outlive the plan, and cannot release what the policy
// denies (R3 and policy denials never reach WAITING_APPROVAL). The grant is
// stored on the record; callers write the separate audit trail.
//
// A release of an R2 action must name the incident it belongs to. The grant
// covers the plan's one target, lapses after BreakGlassTTL when it was not
// dispatched, and stays open for a second person's review
// (ReviewBreakGlass). While an effect on the target is unknown, nothing —
// not even break-glass — dispatches another write to it (Execute).
func (rt *Runtime) BreakGlass(ctx context.Context, tenantID, actionID, actor, intentHash, justification, incidentRef string) (Record, error) {
	rec, err := rt.Store.GetAction(ctx, tenantID, actionID)
	if err != nil {
		return Record{}, err
	}
	if rec.State != StateWaitingApproval {
		return rec, errState(rec, StateWaitingApproval)
	}
	if rec.CompensatesID != "" {
		return rec, fmt.Errorf("%w: compensation requires an independent approval", ErrApprovalMismatch)
	}
	if intentHash != rec.IntentHash {
		return rec, fmt.Errorf("%w: intent hash does not match the current plan", ErrApprovalMismatch)
	}
	justification = strings.TrimSpace(justification)
	if len([]rune(justification)) < MinJustification {
		return rec, fmt.Errorf("%w: a break-glass justification of at least %d characters is required",
			ErrApprovalMismatch, MinJustification)
	}
	if rec.Risk == "R3" || rec.PolicyVerdict == "deny" {
		return rec, fmt.Errorf("%w: the framework floor cannot be overridden", ErrApprovalMismatch)
	}
	if rec.Approvals > 1 {
		return rec, fmt.Errorf("%w: emergency release cannot satisfy a multi-party approval", ErrApprovalMismatch)
	}
	incidentRef = strings.TrimSpace(incidentRef)
	if rec.Risk == domain.RiskR2 && incidentRef == "" {
		return rec, fmt.Errorf("%w: a break-glass release of an R2 action must name its incident", ErrApprovalMismatch)
	}
	if len(incidentRef) > 200 {
		return rec, fmt.Errorf("%w: incident reference is too long", ErrApprovalMismatch)
	}
	now := rt.now()
	prev := rec.Version
	if !now.Before(rec.ExpiresAt) {
		rec.State, rec.Reason, rec.UpdatedAt = StateRejected, "approval window expired", now
		return rt.Store.UpdateAction(ctx, rec, prev)
	}
	j := cpkit.Truncate(justification, 2000)
	rec.ApprovalLog = append(rec.ApprovalLog, Approval{ApproverID: actor, Decision: "break_glass",
		IntentHash: intentHash, Comment: j, At: now})
	bgTTL := rt.BreakGlassTTL
	if bgTTL <= 0 {
		bgTTL = 15 * time.Minute
	}
	until := now.Add(bgTTL)
	if rec.ExpiresAt.Before(until) {
		until = rec.ExpiresAt
	}
	rec.BreakGlass = &BreakGlassGrant{Actor: actor, Justification: j, IntentHash: intentHash, At: now,
		IncidentRef: incidentRef, Scope: rec.LockKey(), ExpiresAt: until}
	rec.State, rec.Reason, rec.UpdatedAt = StateReady, "released by break-glass ("+actor+")", now
	out, err := rt.Store.UpdateAction(ctx, rec, prev)
	if err == nil {
		rt.obs().BreakGlass()
		rt.obs().ApprovalLag("break_glass", now.Sub(rec.CreatedAt))
		rt.log().Warn("action released by break-glass", "tenant", tenantID, "work_id", out.WorkID,
			"action_id", out.ID, "action", out.ActionName, "target", out.TargetRef, "risk", out.Risk, "actor", actor)
	}
	return out, err
}

// ReviewBreakGlass records the after-the-fact review of an emergency
// release by a second person. The reviewer cannot be the releaser.
func (rt *Runtime) ReviewBreakGlass(ctx context.Context, tenantID, actionID, reviewer, comment string) (Record, error) {
	rec, err := rt.Store.GetAction(ctx, tenantID, actionID)
	if err != nil {
		return Record{}, err
	}
	switch {
	case rec.BreakGlass == nil:
		return rec, fmt.Errorf("%w: action %s was not released by break-glass", ErrInvalidState, rec.ID)
	case rec.BreakGlass.Review != nil:
		return rec, nil // idempotent: the first review stands
	case reviewer == "" || reviewer == rec.BreakGlass.Actor:
		return rec, fmt.Errorf("%w: a break-glass release is reviewed by a second person", ErrApprovalMismatch)
	}
	prev := rec.Version
	now := rt.now()
	rec.BreakGlass.Review = &BreakGlassReview{Reviewer: reviewer, Comment: cpkit.Truncate(comment, 2000), At: now}
	rec.UpdatedAt = now
	return rt.Store.UpdateAction(ctx, rec, prev)
}

// ErrApprovalMismatch is returned for approvals that do not bind the plan.
var ErrApprovalMismatch = errors.New("approval does not match the action")

// Expire rejects a waiting action whose approval window passed.
func (rt *Runtime) Expire(ctx context.Context, tenantID, actionID string) (Record, error) {
	rec, err := rt.Store.GetAction(ctx, tenantID, actionID)
	if err != nil || rec.State != StateWaitingApproval || rt.now().Before(rec.ExpiresAt) {
		return rec, err
	}
	prev := rec.Version
	rec.State, rec.Reason, rec.UpdatedAt = StateRejected, "approval window expired", rt.now()
	rt.obs().ApprovalLag("expired", rec.UpdatedAt.Sub(rec.CreatedAt))
	return rt.Store.UpdateAction(ctx, rec, prev)
}

const actionResultTimeout = 10 * time.Second

func (rt *Runtime) Execute(ctx context.Context, tenantID, actionID string) (Record, error) {
	return rt.execute(ctx, tenantID, actionID, nil)
}

func (rt *Runtime) ExecuteClaimed(ctx context.Context, tenantID, actionID string, authority WorkAuthority) (Record, error) {
	if authority.WorkID == "" || authority.ExpectedVersion <= 0 || authority.LeaseOwner == "" || authority.LeaseEpoch <= 0 {
		return Record{}, fmt.Errorf("%w: incomplete Work authority", ErrPrecondition)
	}
	return rt.execute(ctx, tenantID, actionID, &authority)
}

func (rt *Runtime) execute(ctx context.Context, tenantID, actionID string, authority *WorkAuthority) (out Record, err error) {
	ctx, sp := span(ctx, "action.execute", attribute.String("action_id", actionID))
	defer func() { endSpan(sp, &out, &err) }()
	if err := ctx.Err(); err != nil {
		return Record{}, err
	}
	rec, err := rt.Store.GetAction(ctx, tenantID, actionID)
	if err != nil {
		return Record{}, err
	}
	if rec.State != StateReady {
		return rec, errState(rec, StateReady)
	}
	dispatchStore, atomicDispatch := rt.Store.(DispatchStore)
	saveRefusal := rt.Store.UpdateAction
	if authority != nil {
		store, ok := rt.Store.(ClaimedDispatchStore)
		if !ok || authority.WorkID != rec.WorkID {
			return rec, fmt.Errorf("%w: scheduler execution requires atomic dispatch for the owning Work", ErrPrecondition)
		}
		saveRefusal = func(ctx context.Context, record Record, version int64) (Record, error) {
			return store.RejectDispatch(ctx, record, version, *authority)
		}
	}
	reject := func(record Record, reason string) (Record, error) {
		rt.obs().Denied(rejectClass(reason))
		record.State, record.Reason, record.UpdatedAt = StateRejected, reason, rt.now()
		out, err := saveRefusal(ctx, record, record.Version)
		if err != nil {
			return record, err
		}
		return out, fmt.Errorf("%w: %s", ErrPrecondition, reason)
	}
	compensating := rec.CompensatesID != ""
	if compensating && (rec.RestoreEffectKey == "" || rec.TargetUID == "" || rec.TargetVersion == "" || rec.BreakGlass != nil) {
		return reject(rec, "precondition failed: compensation has no approved provider evidence")
	}
	if len(rt.Allowed) > 0 && !slices.Contains(rt.Allowed, rec.ActionName) {
		return reject(rec, "policy: action is no longer enabled at this rollout stage")
	}
	if !rt.allowsTarget(rec.TargetRef) {
		return reject(rec, "policy: target is no longer inside the enabled resource scope")
	}
	exec, ok := rt.Registry.Lookup(rec.ActionName)
	if !ok || exec.Descriptor().Version != rec.ActionVersion {
		rt.obs().Dispatch(rec.ActionName, string(rec.Risk), "refused")
		return reject(rec, "action implementation changed since the plan was approved")
	}
	desc := exec.Descriptor()
	if rec.DescriptorHash != "" && desc.ContractHash() != rec.DescriptorHash {
		// Same version string, different contract (schema, risk,
		// idempotency): the approved plan must not be read as new arguments.
		rt.obs().Dispatch(rec.ActionName, string(rec.Risk), "refused")
		return reject(rec, "action implementation changed since the plan was approved (descriptor contract differs)")
	}
	now := rt.now()
	if !now.Before(rec.ExpiresAt) {
		rt.obs().Dispatch(rec.ActionName, string(rec.Risk), "refused")
		return reject(rec, "plan expired before dispatch")
	}
	if g := rec.BreakGlass; g != nil && !g.ExpiresAt.IsZero() && !now.Before(g.ExpiresAt) {
		rt.obs().Dispatch(rec.ActionName, string(rec.Risk), "refused")
		return reject(rec, "plan expired before dispatch: the break-glass grant lapsed")
	}
	// Policy re-check: a stricter policy since approval wins.
	d := rt.evaluatePolicy(ctx, desc, rec.Plan, now)
	if d.Verdict == policy.Deny || d.PolicyVersion != rec.PolicyVersion || d.Risk != rec.Risk {
		return reject(rec, "policy changed since the plan was approved: "+d.Reason)
	}
	required := max(d.RequiredApprovals, rec.Approvals)
	preauthorized := !compensating && rt.preauthorized(ProposeRequest{WritesMode: "preauthorized"}, desc, d)
	distinct := rt.RequireDistinctApprover || compensating
	if compensating {
		required = max(required, 1)
	}
	// Fresh world check: the target must still be the version we planned on.
	if rt.World != nil && (desc.VersionFact != "" || len(desc.RequiredFacts) > 0) {
		required := append([]string(nil), desc.RequiredFacts...)
		if desc.VersionFact != "" {
			required = append(required, desc.VersionFact)
		}
		fresh := rt.FreshFor
		if fresh <= 0 {
			fresh = 5 * time.Minute
		}
		snap, err := rt.World.Snapshot(ctx, world.SnapshotRequest{TenantID: tenantID, Subjects: []string{rec.TargetRef},
			Required: required, MaxAge: fresh})
		if err != nil {
			return rec, err
		}
		probs := append(freshnessProblems(&snap, rec.TargetRef, required),
			rt.qualityProblems(ctx, tenantID, rec.TargetRef, required, &snap)...)
		if len(probs) > 0 {
			rt.obs().Dispatch(rec.ActionName, string(rec.Risk), "refused")
			return reject(rec, "precondition failed: "+strings.Join(probs, "; "))
		}
		if desc.VersionFact != "" {
			f, _, conflict := snap.Value(rec.TargetRef, desc.VersionFact)
			if conflict && rt.Quality == nil {
				return reject(rec, "precondition failed: sources disagree on "+desc.VersionFact)
			}
			if f.Value != rec.TargetVersion {
				return reject(rec, fmt.Sprintf("precondition failed: target version is %q, plan was for %q",
					f.Value, rec.TargetVersion))
			}
		}
	}
	// The target as a resource, not as a name: every alias of it is checked
	// against both ledgers and locked under one canonical ref.
	id, refs, effectTargets, err := rt.identity(ctx, tenantID, rec.TargetRef)
	if err != nil {
		if errors.Is(err, ErrAmbiguousTarget) {
			return reject(rec, "precondition failed: "+err.Error())
		}
		return rec, err
	}
	if rec.TargetIdentity != "" && rt.Identity != nil && id.Digest() != rec.TargetIdentity {
		// Same name, different resource (recreated, re-pointed alias): the
		// approval was for the old one.
		rt.obs().Dispatch(rec.ActionName, string(rec.Risk), "refused")
		return reject(rec, "precondition failed: target identity changed since the plan was approved")
	}
	lockKey := rec.LockKey()
	if rt.Identity != nil {
		lockKey = id.Ref
	}
	var decisionID string
	if rt.Security != nil && desc.Risk.HasSideEffects() {
		if !rt.allowsTarget(lockKey) {
			return reject(rec, "policy: resolved target is outside the enabled resource scope")
		}
		if !rt.DryRun && (!atomicDispatch || (rt.productionSecurity() && (id.UID == "" || rec.TargetUID != id.UID))) {
			return reject(rec, "production dispatch requires an atomic store and a pinned provider identity")
		}
		decision, err := rt.authorize(ctx, rec.Plan, lockKey, rt.now())
		if err != nil {
			return rec, err
		}
		if decision.Effect != security.Allow && decision.Effect != security.RequireApproval {
			return reject(rec, "action authorization denied")
		}
		required = max(required, decision.RequiredApprovals)
		if rt.productionSecurity() {
			required = max(required, 1)
		}
		decisionID = decision.DecisionID
		if decisionID == "" {
			return reject(rec, "action authorization was not recorded")
		}
	}
	for _, ap := range rec.ApprovalLog {
		if ap.Decision != "preauthorized" || (ap.Recommendation == nil && !slices.Contains(rt.Reviewed, rec.ActionName)) {
			continue
		}
		if !preauthorized || ap.Recommendation == nil || !slices.Contains(rt.Reviewed, rec.ActionName) {
			return reject(rec, "reviewed authorization policy changed")
		}
		current, err := rt.recommend(ctx, rec.Plan)
		if err != nil {
			return rec, err
		}
		if current == nil || cpkit.MustHash(current) != cpkit.MustHash(ap.Recommendation) {
			return reject(rec, "reviewed recovery evidence changed")
		}
	}
	if !rec.ApprovalsSatisfied(required, preauthorized, distinct, nil, rt.now()) {
		return reject(rec, "current policy requires a valid approval quorum")
	}
	if uf, ok := rt.Store.(UnsettledFinder); ok && (!atomicDispatch || rt.DryRun) {
		// An unknown effect outlives its lock: while one is open on the
		// resource, no other write is dispatched to it (INV-05).
		open, err := uf.UnsettledActions(ctx, tenantID, refs, rec.ID, 1)
		if err != nil {
			return rec, err
		}
		if len(open) > 0 {
			rt.obs().Denied("target_busy")
			return rec, fmt.Errorf("%w: action %s on %s is %s; reconcile or resolve it first", ErrTargetBusy, open[0].ID,
				open[0].TargetRef, open[0].State)
		}
	}
	if rt.Effects != nil {
		open, err := rt.Effects.KernelEffects(ctx, tenantID, effectTargets, true, 5)
		if err != nil {
			return rec, fmt.Errorf("read kernel effect ledger: %w", err)
		}
		if len(open) > 0 {
			e := open[0]
			rt.log().Warn("action dispatch waits for a kernel effect", "action_id", rec.ID, "target", rec.TargetRef,
				"effect_id", e.ID, "effect_state", e.State, "run_id", e.RunID)
			rt.obs().Denied("pending_effect")
			return rec, fmt.Errorf("%w: effect %s of run %s is %s on %s", ErrPendingEffect, e.ID, e.RunID, e.State, e.Target)
		}
	}
	lockTTL := rt.LockTTL
	if lockTTL <= 0 {
		lockTTL = time.Hour
	}
	if rt.DryRun {
		// Stage G3: everything a dispatch would check has passed. Nothing is
		// locked or sent, and the record says so — it is never APPLIED.
		prev := rec.Version
		rec.State, rec.DryRun, rec.DispatchClass, rec.UpdatedAt = StateRejected, true, DefinitelyNotSent, now
		rec.Reason = "dry-run: the plan passed every dispatch check; dispatch is simulated at this rollout stage"
		rt.obs().Dispatch(rec.ActionName, string(rec.Risk), "dry_run")
		out, err := saveRefusal(ctx, rec, prev)
		if err != nil {
			return rec, err
		}
		return out, fmt.Errorf("%w: %s", ErrPrecondition, out.Reason)
	}
	var resources []quota.Quote
	if len(rec.Resources) > 0 {
		if !atomicDispatch {
			return reject(rec, "resource reservations require an atomic dispatch store")
		}
		resources, err = refreshResources(ctx, exec, rec.Plan)
		if errors.Is(err, ErrPrecondition) {
			return reject(rec, err.Error())
		}
		if err != nil {
			return rec, err
		}
	}
	if !atomicDispatch {
		got, holder, err := rt.Store.LockTarget(ctx, tenantID, lockKey, rec.ID, now.Add(lockTTL), now)
		if err != nil {
			return rec, err
		}
		if !got {
			rt.obs().Denied("target_busy")
			return rec, fmt.Errorf("%w: %s is held by action %s", ErrTargetBusy, lockKey, holder)
		}
	}
	rec.LockRef = lockKey
	// Ledger first: once DISPATCHED is committed the call may happen, and a
	// crash from here on is an unknown effect, never a silent retry.
	timeout := desc.Timeout
	if timeout <= 0 {
		timeout = time.Minute
	}
	dispatchedAt := rt.now()
	executionDeadline := dispatchedAt.Add(timeout)
	dispatchDeadline := executionDeadline.Add(actionResultTimeout)
	ready := rec
	prev := rec.Version
	rec.State, rec.MayHaveDispatched = StateDispatched, true
	rec.DispatchedAt, rec.DispatchDeadline, rec.UpdatedAt = &dispatchedAt, &dispatchDeadline, dispatchedAt
	if atomicDispatch {
		rec, err = dispatchStore.ClaimDispatch(ctx, rec, prev, DispatchClaim{
			Authority: authority,
			Resources: resources, TargetRefs: refs, KernelTargets: effectTargets, LockUntil: now.Add(lockTTL),
			DecisionID: decisionID, RequiredApprovals: required,
			Preauthorized: preauthorized, DistinctApprover: distinct,
		})
	} else {
		rec, err = rt.Store.UpdateAction(ctx, rec, prev)
	}
	if err != nil {
		if errors.Is(err, quota.ErrExhausted) {
			rt.obs().Denied("resource_budget")
			return ready, err
		}
		if errors.Is(err, ErrPrecondition) {
			// The Work authority check rolled back before dispatch. Persist a
			// refusal so an old generation cannot spin forever as READY.
			out, rejectErr := reject(ready, "precondition failed: "+err.Error())
			if errors.Is(rejectErr, ErrPrecondition) {
				rt.unlockTarget(ctx, tenantID, lockKey, ready.ID)
			}
			return out, rejectErr
		}
		// Do not release the lock: on a version conflict another executor
		// owns this dispatch, and an ambiguous commit may have dispatched.
		// The lock expires on its own.
		return Record{}, err
	}
	var result json.RawMessage
	var xerr error
	// Authorization linearizes at the durable dispatch intent above. A
	// cancellation already observable here can still avoid the external call;
	// cancellation after the call starts cannot promise to undo its effect.
	callerErr := ctx.Err()
	sendAt := rt.now()
	remaining := min(timeout, executionDeadline.Sub(sendAt))
	switch {
	case callerErr != nil:
		xerr = fmt.Errorf("%w: caller cancelled before execution: %v", ErrNotApplied, callerErr)
	case !sendAt.Before(rec.ExpiresAt), rec.BreakGlass != nil && !sendAt.Before(rec.BreakGlass.ExpiresAt):
		xerr = fmt.Errorf("%w: approval expired before sending", ErrNotApplied)
	case remaining <= 0:
		xerr = fmt.Errorf("%w: execution deadline elapsed before sending", ErrNotApplied)
	default:
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), remaining)
		result, xerr = rt.send(cctx, exec, rec, authority)
		cancel()
	}
	done := rt.now()
	prev = rec.Version
	rec.UpdatedAt = done
	var extPending *ExternalApprovalPendingError
	switch {
	case errors.Is(xerr, ErrSimulated) || xerr == nil && reportsDryRun(result):
		rec.State, rec.Result, rec.DispatchClass = StateFailed, boundJSON(result), Simulated
		rec.DryRun, rec.MayHaveDispatched = true, false
		rec.Reason, rec.LastError = ErrSimulated.Error(), ErrSimulated.Error()
		rt.obs().Dispatch(rec.ActionName, string(rec.Risk), "dry_run")
	case errors.As(xerr, &extPending):
		pollEvery := extPending.PollEvery
		if pollEvery <= 0 {
			pollEvery = 15 * time.Second
		}
		waitTimeout := extPending.WaitTimeout
		if waitTimeout <= 0 {
			waitTimeout = 30 * time.Minute
		}
		nextCheck := done.Add(pollEvery)
		waitDeadline := done.Add(waitTimeout)
		if waitDeadline.Before(nextCheck) {
			nextCheck = waitDeadline
		}
		rec.State = StateDispatched
		rec.DispatchClass = AcceptedPendingApproval
		rec.Result = boundJSON(extPending.Receipt)
		rec.DispatchDeadline = &nextCheck
		rec.Reason = cpkit.Truncate(extPending.Error(), 500)
		rec.ExternalWait = &ExternalApprovalWait{
			Provider:      extPending.Provider,
			RequestRef:    extPending.RequestRef,
			RequestUID:    extPending.RequestUID,
			Phase:         extPending.Phase,
			AcceptedAt:    done,
			PollEvery:     cpkit.Duration(pollEvery),
			WaitDeadline:  waitDeadline,
			LastCheckedAt: done,
		}
		if rt.extendApprovalLock(context.WithoutCancel(ctx), &rec, done) {
			rt.obs().Dispatch(rec.ActionName, string(rec.Risk), "external_approval_pending")
		}
	case xerr == nil:
		rec.State, rec.Result, rec.DispatchClass = StateApplied, boundJSON(result), ConfirmedApplied
		rt.obs().Dispatch(rec.ActionName, string(rec.Risk), "applied")
	case errors.Is(xerr, ErrNotApplied):
		rec.State, rec.LastError, rec.DispatchClass = StateFailed, cpkit.Truncate(xerr.Error(), 1000), DefinitelyNotSent
		rt.obs().Dispatch(rec.ActionName, string(rec.Risk), "not_applied")
	default:
		// Anything the executor cannot prove harmless may have been sent.
		rec.State, rec.LastError, rec.DispatchClass = StateEffectUnknown, cpkit.Truncate(xerr.Error(), 1000), PossiblyDispatched
		rt.obs().EffectUnknown("dispatch_error")
		rt.obs().Dispatch(rec.ActionName, string(rec.Risk), "unknown")
	}
	// The caller may be gone after an external effect. Retain its tenant
	// scope while giving the result commit a finite independent lifetime.
	resultCtx, resultCancel := context.WithTimeout(context.WithoutCancel(ctx), actionResultTimeout)
	defer resultCancel()
	out, err = rt.Store.UpdateAction(resultCtx, rec, prev)
	if err != nil {
		// The effect may have happened but its result is not durable: the
		// record stays DISPATCHED and the recovery sweep turns it into
		// EFFECT_UNKNOWN. Never report success here.
		return rec, fmt.Errorf("record action result: %w", err)
	}
	if out.State == StateFailed {
		rt.unlockTarget(resultCtx, tenantID, out.LockKey(), out.ID)
	}
	rt.log().Info("action dispatched", "tenant", tenantID, "work_id", out.WorkID, "action_id", out.ID,
		"action", out.ActionName, "target", out.TargetRef, "state", out.State)
	return out, callerErr
}

func reportsDryRun(result json.RawMessage) bool {
	var reported struct {
		DryRun bool `json:"dry_run"`
	}
	return json.Unmarshal(result, &reported) == nil && reported.DryRun
}

func boundJSON(b json.RawMessage) json.RawMessage {
	if len(b) == 0 || !json.Valid(b) {
		return nil
	}
	if len(b) > 256<<10 {
		return json.RawMessage(`{"truncated":true}`)
	}
	return b
}

// rejectClass maps a dispatch-time rejection to a bounded metric label.
func rejectClass(reason string) string {
	switch {
	case strings.HasPrefix(reason, "policy"):
		return "policy"
	case strings.HasPrefix(reason, "precondition"):
		return "precondition"
	case strings.HasPrefix(reason, "plan expired"):
		return "expired"
	}
	return "implementation_changed"
}

// ErrPrecondition is returned when a dispatch-time check refused the action.
var ErrPrecondition = errors.New("action precondition failed")

// Reconcile resolves a stale DISPATCHED or EFFECT_UNKNOWN action with a
// read-only Inspect. It never re-executes. Unresolvable effects go to
// MANUAL_RECOVERY.
func (rt *Runtime) Reconcile(ctx context.Context, tenantID, actionID string) (Record, error) {
	rec, err := rt.Store.GetAction(ctx, tenantID, actionID)
	if err != nil {
		return Record{}, err
	}
	if rec.State == StateDispatched {
		now := rt.now()
		if next := rec.ReconcileAfter(); now.Before(next) {
			return rec, fmt.Errorf("%w: dispatch is in flight until %s", ErrInvalidState, next.Format(time.RFC3339))
		}
		if rec.ExternalWait != nil {
			return rt.reconcileExternalWait(ctx, rec, now)
		}
		prev := rec.Version
		rt.obs().EffectUnknown("lost_result")
		rec.State, rec.UpdatedAt, rec.DispatchClass = StateEffectUnknown, now, PossiblyDispatched
		rec.LastError = "no result was recorded after dispatch (worker crash or lost commit)"
		if rec, err = rt.Store.UpdateAction(ctx, rec, prev); err != nil {
			return rec, err
		}
	}
	if rec.State != StateEffectUnknown {
		return rec, errState(rec, StateDispatched, StateEffectUnknown)
	}
	exec, ok := rt.Registry.Lookup(rec.ActionName)
	var ir InspectResult
	var ierr error = ErrUnsupported
	started := time.Now()
	if ok && matchesExecutor(rec, exec) && exec.Descriptor().IdempotencyMode != IdemNone {
		cctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		ir, ierr = exec.Inspect(cctx, rec.Plan)
		cancel()
	}
	result := "unknown"
	switch {
	case ierr != nil && !errors.Is(ierr, ErrUnsupported):
		result = "error"
	case ierr == nil && ir.Applied != nil && *ir.Applied:
		result = "applied"
	case ierr == nil && ir.Applied != nil:
		result = "not_applied"
	}
	rt.obs().Reconciled(result, time.Since(started))
	prev := rec.Version
	rec.UpdatedAt = rt.now()
	switch {
	case ierr == nil && ir.Applied != nil && *ir.Applied:
		rec.State, rec.Inspect, rec.DispatchClass = StateApplied, &ir, ConfirmedApplied
	case ierr == nil && ir.Applied != nil:
		// Proven not applied. It is still not retried automatically: a
		// human (or a new plan) decides whether to try again.
		rec.State, rec.Inspect, rec.Reason = StateManualRecovery, &ir, "inspect: effect not applied; re-plan or retry manually"
	default:
		rec.State, rec.Reason = StateManualRecovery, "effect could not be determined"
		if ierr != nil {
			rec.Reason += ": " + cpkit.Truncate(ierr.Error(), 300)
		}
	}
	return rt.Store.UpdateAction(ctx, rec, prev)
}

func matchesExecutor(rec Record, exec Executor) bool {
	d := exec.Descriptor()
	return d.Version == rec.ActionVersion && (rec.DescriptorHash == "" || d.ContractHash() == rec.DescriptorHash)
}

// An accepted external request must remain recorded even when renewal fails.
// Only advance its next read-only inspection, never retry the dispatch.
func (rt *Runtime) extendApprovalLock(ctx context.Context, rec *Record, now time.Time) bool {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	ok, err := rt.Store.ExtendTarget(ctx, rec.TenantID, rec.LockKey(), rec.ID, rec.ExternalWait.WaitDeadline.Add(actionResultTimeout))
	if err == nil && ok {
		return true
	}
	rt.log().Warn("failed to extend target lock for external approval wait",
		"tenant", rec.TenantID, "action_id", rec.ID, "target", rec.TargetRef, "err", err)
	rt.obs().Dispatch(rec.ActionName, string(rec.Risk), "external_approval_lock_extend_failed")
	if retry := now.Add(5 * time.Second); retry.Before(*rec.DispatchDeadline) {
		rec.DispatchDeadline = &retry
	}
	return false
}

func (rt *Runtime) reconcileExternalWait(ctx context.Context, rec Record, now time.Time) (Record, error) {
	exec, ok := rt.Registry.Lookup(rec.ActionName)
	var ir InspectResult
	var ierr error = ErrUnsupported
	if ok && matchesExecutor(rec, exec) && exec.Descriptor().IdempotencyMode != IdemNone {
		cctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		ir, ierr = exec.Inspect(cctx, rec.Plan)
		cancel()
	}
	prev := rec.Version
	rec.UpdatedAt = now
	if ir.ExternalPhase != "" && rec.ExternalWait != nil {
		rec.ExternalWait.Phase = ir.ExternalPhase
	}
	if rec.ExternalWait != nil {
		rec.ExternalWait.LastCheckedAt = now
	}
	switch {
	case ierr == nil && ir.Applied != nil && *ir.Applied:
		rec.State, rec.Inspect, rec.DispatchClass = StateApplied, &ir, ConfirmedApplied
		rec.Reason = "external operator approved and applied action"
		return rt.Store.UpdateAction(ctx, rec, prev)
	case ierr == nil && ir.Applied != nil && !*ir.Applied:
		rec.State, rec.Inspect, rec.DispatchClass = StateFailed, &ir, DefinitelyNotSent
		rec.Reason = "rejected or cancelled by external operator before mutation"
		rec.LastError = rec.Reason
		out, err := rt.Store.UpdateAction(ctx, rec, prev)
		if err == nil {
			rt.unlockTarget(ctx, rec.TenantID, out.LockKey(), out.ID)
		}
		return out, err
	case ierr == nil && ir.ExternalPending && rec.ExternalWait != nil && now.Before(rec.ExternalWait.WaitDeadline):
		poll := rec.ExternalWait.PollEvery.D()
		if poll <= 0 {
			poll = 15 * time.Second
		}
		next := now.Add(poll)
		if rec.ExternalWait.WaitDeadline.Before(next) {
			next = rec.ExternalWait.WaitDeadline
		}
		rec.DispatchDeadline = &next
		rec.Inspect = &ir
		rt.extendApprovalLock(ctx, &rec, now)
		return rt.Store.UpdateAction(ctx, rec, prev)
	default:
		// Deadline elapsed or inspection became ambiguous: transition through
		// EFFECT_UNKNOWN to MANUAL_RECOVERY without retrying external writes.
		rt.obs().EffectUnknown("external_wait_timeout")
		rec.State, rec.DispatchClass = StateEffectUnknown, PossiblyDispatched
		rec.LastError = "external approval wait timed out or returned ambiguous state"
		if ierr != nil {
			rec.LastError += ": " + cpkit.Truncate(ierr.Error(), 300)
		}
		mid, err := rt.Store.UpdateAction(ctx, rec, prev)
		if err != nil {
			return rec, err
		}
		midPrev := mid.Version
		mid.State = StateManualRecovery
		mid.Inspect = &ir
		mid.Reason = mid.LastError
		mid.UpdatedAt = now
		return rt.Store.UpdateAction(ctx, mid, midPrev)
	}
}

// CancelExternal withdraws a pending external approval request when its owning
// Work is cancelled. It never claims cancellation succeeded unless the executor
// proves no target mutation occurred.
func (rt *Runtime) CancelExternal(ctx context.Context, tenantID, actionID, reason string) (Record, error) {
	rec, err := rt.Store.GetAction(ctx, tenantID, actionID)
	if err != nil {
		return Record{}, err
	}
	if rec.State != StateDispatched || rec.ExternalWait == nil {
		return rec, nil
	}
	now := rt.now()
	exec, ok := rt.Registry.Lookup(rec.ActionName)
	var ir InspectResult
	var cerr error = ErrUnsupported
	if ok && matchesExecutor(rec, exec) {
		if canceller, ok := exec.(ExternalCanceller); ok {
			cctx, cancel := context.WithTimeout(ctx, 30*time.Second)
			ir, cerr = canceller.CancelExternal(cctx, rec.Plan, *rec.ExternalWait, reason)
			cancel()
		}
	}
	prev := rec.Version
	rec.UpdatedAt = now
	rec.ExternalWait.LastCheckedAt = now
	switch {
	case cerr == nil && ir.Applied != nil && !*ir.Applied:
		rec.ExternalWait.CancelStatus = "cancelled_before_apply"
		rec.State, rec.Inspect, rec.DispatchClass = StateFailed, &ir, DefinitelyNotSent
		rec.Reason = "cancelled while awaiting external approval: " + cpkit.Truncate(reason, 300)
		rec.LastError = rec.Reason
		out, err := rt.Store.UpdateAction(ctx, rec, prev)
		if err == nil {
			rt.unlockTarget(ctx, tenantID, out.LockKey(), out.ID)
		}
		return out, err
	case cerr == nil && ir.Applied != nil && *ir.Applied:
		rec.ExternalWait.CancelStatus = "already_applied"
		rec.State, rec.Inspect, rec.DispatchClass = StateApplied, &ir, ConfirmedApplied
		rec.Reason = "external operator applied action before cancellation arrived"
		return rt.Store.UpdateAction(ctx, rec, prev)
	default:
		rec.ExternalWait.CancelStatus = "cancel_uncertain"
		rt.obs().EffectUnknown("external_cancel_uncertain")
		rec.State, rec.DispatchClass = StateEffectUnknown, PossiblyDispatched
		rec.LastError = "external cancellation outcome uncertain"
		if cerr != nil {
			rec.LastError += ": " + cpkit.Truncate(cerr.Error(), 300)
		}
		mid, err := rt.Store.UpdateAction(ctx, rec, prev)
		if err != nil {
			return rec, err
		}
		midPrev := mid.Version
		mid.State, mid.Inspect, mid.Reason, mid.UpdatedAt = StateManualRecovery, &ir, mid.LastError, now
		return rt.Store.UpdateAction(ctx, mid, midPrev)
	}
}

// Resolve is the human reconciliation of an uncertain action: applied=true
// moves it to APPLIED (verification continues), false to FAILED.
func (rt *Runtime) Resolve(ctx context.Context, tenantID, actionID, actor string, applied bool, comment string) (Record, error) {
	rec, err := rt.Store.GetAction(ctx, tenantID, actionID)
	if err != nil {
		return Record{}, err
	}
	if rec.State != StateEffectUnknown && rec.State != StateManualRecovery {
		return rec, errState(rec, StateEffectUnknown, StateManualRecovery)
	}
	prev := rec.Version
	rec.UpdatedAt = rt.now()
	note := "reconciled by " + actor
	if comment != "" {
		note += ": " + cpkit.Truncate(comment, 500)
	}
	if applied {
		rec.State, rec.Reason = StateApplied, note
	} else {
		rec.State, rec.Reason = StateFailed, note
	}
	out, err := rt.Store.UpdateAction(ctx, rec, prev)
	if err == nil && out.State == StateFailed {
		rt.unlockTarget(ctx, tenantID, out.LockKey(), out.ID)
	}
	return out, err
}

func (rt *Runtime) inspectEffect(ctx context.Context, rec *Record, now time.Time) *outcome.Evaluation {
	verdict := outcome.Satisfied
	reason := "executor result (no effect check configured)"
	if rt.RequireEffectVerification || len(rec.Resources) > 0 {
		verdict, reason = outcome.Inconclusive, "no independent inspection confirmed the effect"
	}
	if exec, ok := rt.Registry.Lookup(rec.ActionName); ok && matchesExecutor(*rec, exec) {
		cctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		ir, ierr := exec.Inspect(cctx, rec.Plan)
		cancel()
		switch {
		case ierr == nil && ir.Applied != nil && !*ir.Applied:
			verdict, reason = outcome.NotSatisfied, "inspect: effect not present"
		case ierr == nil && ir.Applied != nil && ir.Ready != nil && !*ir.Ready:
			verdict, reason = outcome.Inconclusive, "provider has not confirmed convergence"
			rec.Inspect = &ir
			rec.ReadySince = nil
		case ierr == nil && ir.Applied != nil:
			verdict, reason = outcome.Satisfied, "inspect confirmed the effect"
			rec.Inspect = &ir
			if ir.Ready != nil && *ir.Ready && rec.ReadySince == nil {
				rec.ReadySince = &now
			}
		}
	}
	return &outcome.Evaluation{Verdict: verdict, RawVerdict: verdict, EvaluatedAt: now, Reasons: []string{reason}}
}

// VerifyEffect evaluates the effect spec or inspects the result independently.
// An inconclusive result remains VERIFYING up to the deadline. Compatibility
// mode can accept an executor result when no effect spec or inspection is available.
func (rt *Runtime) VerifyEffect(ctx context.Context, tenantID, actionID string, deadline time.Time) (out Record, err error) {
	ctx, sp := span(ctx, "action.effect_verify", attribute.String("action_id", actionID))
	defer func() { endSpan(sp, &out, &err) }()
	rec, err := rt.Store.GetAction(ctx, tenantID, actionID)
	if err != nil {
		return Record{}, err
	}
	if rec.State != StateApplied && rec.State != StateVerifying {
		return rec, errState(rec, StateApplied, StateVerifying)
	}
	now := rt.now()
	prev := rec.Version
	rec.UpdatedAt = now
	switch {
	case rec.DryRun || reportsDryRun(rec.Result):
		rec.EffectEval = &outcome.Evaluation{Verdict: outcome.NotSatisfied, RawVerdict: outcome.NotSatisfied,
			EvaluatedAt: now, Reasons: []string{ErrSimulated.Error()}}
	case rec.Effect == nil:
		rec.EffectEval = rt.inspectEffect(ctx, &rec, now)
	case rt.Outcomes == nil:
		rec.EffectEval = &outcome.Evaluation{Verdict: outcome.Inconclusive, RawVerdict: outcome.Inconclusive,
			EvaluatedAt: now, Reasons: []string{"effect evaluator is unavailable"}}
	default:
		var prevEval *outcome.Evaluation
		if rec.EffectEval != nil {
			prevEval = rec.EffectEval
		}
		ev := rt.Outcomes.Evaluate(ctx, *rec.Effect, outcome.Input{TenantID: tenantID, WorkID: rec.WorkID, Now: now,
			DefaultTarget: rec.TargetRef, Previous: prevEval})
		if rt.RequireEffectVerification && ev.Verdict == outcome.Satisfied &&
			(rec.DispatchedAt == nil || ev.ObservedThrough == nil || !ev.ObservedThrough.After(*rec.DispatchedAt)) {
			ev.Verdict = outcome.Inconclusive
			ev.Reasons = append(ev.Reasons, "effect requires an observation after dispatch")
		}
		if ev.Verdict == outcome.Satisfied && len(rec.Resources) > 0 {
			inspection := rt.inspectEffect(ctx, &rec, now)
			ev.Verdict = inspection.Verdict
			ev.Reasons = append(ev.Reasons, inspection.Reasons...)
		}
		rec.EffectEval = &ev
	}
	rt.assessChange(ctx, &rec, now)
	switch v := rec.EffectEval.Verdict; {
	case rec.RecommendCompensation:
		rec.State = StateDegraded
		rec.Reason = strings.Join(rec.EffectEval.Reasons, "; ")
	case v == outcome.Satisfied:
		rec.State = StateVerified
	case len(rec.Resources) > 0 && (v == outcome.NotSatisfied || !now.Before(deadline)):
		rec.State = StateManualRecovery
		rec.Reason = "resource consumption requires reconciliation: " + strings.Join(rec.EffectEval.Reasons, "; ")
	case v == outcome.NotSatisfied || !now.Before(deadline):
		rec.State = StateDegraded
		rec.Reason = "effect not verified: " + strings.Join(rec.EffectEval.Reasons, "; ")
	default:
		rec.State = StateVerifying
	}
	out, err = rt.Store.UpdateAction(ctx, rec, prev)
	if err == nil && out.State.Settled() {
		rt.unlockTarget(ctx, tenantID, out.LockKey(), out.ID)
		if out.DispatchedAt != nil {
			rt.obs().Verify(out.State, now.Sub(*out.DispatchedAt))
		}
	}
	return out, err
}

func (rt *Runtime) unlockTarget(ctx context.Context, tenantID, lockKey, actionID string) {
	ctx, cancel := context.WithTimeout(ctx, actionResultTimeout)
	defer cancel()
	if err := rt.Store.UnlockTarget(ctx, tenantID, lockKey, actionID); err != nil {
		rt.log().Warn("failed to unlock action target", "tenant", tenantID, "action_id", actionID, "lock_key", lockKey, "err", err)
	}
}

// RecoverStale reconciles interrupted dispatches and verifies orphaned results.
func (rt *Runtime) RecoverStale(ctx context.Context, age time.Duration, limit int) (int, error) {
	now := rt.now()
	recs, err := rt.Store.ListActionRecovery(ctx, now.Add(-age), limit)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, r := range recs {
		if r.State == StateDispatched && now.Before(r.ReconcileAfter()) {
			continue
		}
		var err error
		if r.State == StateApplied || r.State == StateVerifying {
			started := r.CreatedAt
			if r.DispatchedAt != nil {
				started = *r.DispatchedAt
			}
			_, err = rt.VerifyEffect(ctx, r.TenantID, r.ID, started.Add(10*time.Minute))
		} else {
			_, err = rt.Reconcile(ctx, r.TenantID, r.ID)
		}
		if errors.Is(err, ErrVersionConflict) || errors.Is(err, ErrInvalidState) {
			continue
		}
		if err != nil {
			rt.log().Warn("action reconcile", "action_id", r.ID, "err", err)
			continue
		}
		n++
	}
	return n, nil
}
