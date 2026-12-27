package action

import (
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/quota"
)

// Preview provenance values (§9.1 #6): explicitly distinguish mutations
// validated by a real backend dry-run API (e.g. Kubernetes ?dryRun=All) from
// purely local static diff computation.
const (
	PreviewLocalComputed = "local_computed"
	PreviewServerDryRun  = "server_dry_run"
)

// FieldDiff represents one before/after field change shown on an approval card.
type FieldDiff struct {
	Field  string `json:"field"`
	Before string `json:"before"`
	After  string `json:"after"`
}

// ChangePreview describes the expected mutation, impact, rollback prerequisite
// and dry-run provenance computed during preflight (§4.4 / §9.1 #6).
type ChangePreview struct {
	// Provenance is "server_dry_run" when validated against the provider's
	// server-side dry-run endpoint, or "local_computed" when derived locally.
	Provenance           string      `json:"provenance"`
	Diffs                []FieldDiff `json:"diffs,omitempty"`
	EstimatedImpact      string      `json:"estimated_impact,omitempty"`
	RollbackPrerequisite string      `json:"rollback_prerequisite,omitempty"`
	IrreversibleRisk     string      `json:"irreversible_risk,omitempty"`
}

// ApprovalCard aggregates every pinned condition an approver must inspect on a
// single card (§4.4 / §9.1 #6): target UID, target version, field diffs,
// policy version, expiry, intent hash, rollback prerequisite and verification
// window. Modifying any protected condition changes IntentHash and invalidates
// prior approvals.
type ApprovalCard struct {
	ActionID           string           `json:"action_id"`
	WorkID             string           `json:"work_id"`
	Generation         int              `json:"generation"`
	State              State            `json:"state"`
	ActionName         string           `json:"action_name"`
	ActionVersion      string           `json:"action_version"`
	Risk               domain.RiskClass `json:"risk"`
	BlastRadius        string           `json:"blast_radius,omitempty"`
	TargetRef          string           `json:"target_ref"`
	TargetUID          string           `json:"target_uid,omitempty"`
	TargetIdentity     string           `json:"target_identity,omitempty"`
	TargetVersion      string           `json:"target_version,omitempty"`
	PolicyVersion      string           `json:"policy_version"`
	IntentHash         string           `json:"intent_hash"`
	ExpiresAt          time.Time        `json:"expires_at"`
	RequiredApprovals  int              `json:"required_approvals"`
	Resources          []quota.Demand   `json:"resources,omitempty"`
	Preview            *ChangePreview   `json:"preview,omitempty"`
	VerificationWindow cpkit.Duration   `json:"verification_window,omitempty"`
	StableFor          cpkit.Duration   `json:"stable_for,omitempty"`
	SupportsRollback   bool             `json:"supports_rollback"`
	CompensationAction string           `json:"compensation_action,omitempty"`
	EvidenceRefs       []string         `json:"evidence_refs,omitempty"`
}

// BuildApprovalCard projects a persisted Record (and optional executor
// descriptor + Work verification window) onto a single auditable approval card.
func BuildApprovalCard(rec Record, desc *Descriptor, verifyWindow, stableFor cpkit.Duration) ApprovalCard {
	card := ApprovalCard{
		ActionID:           rec.ID,
		WorkID:             rec.WorkID,
		Generation:         rec.Generation,
		State:              rec.State,
		ActionName:         rec.ActionName,
		ActionVersion:      rec.ActionVersion,
		Risk:               rec.Risk,
		BlastRadius:        rec.BlastRadius,
		TargetRef:          rec.TargetRef,
		TargetUID:          rec.TargetUID,
		TargetIdentity:     rec.TargetIdentity,
		TargetVersion:      rec.TargetVersion,
		PolicyVersion:      rec.PolicyVersion,
		IntentHash:         rec.IntentHash,
		ExpiresAt:          rec.ExpiresAt,
		RequiredApprovals:  rec.Approvals,
		Resources:          rec.Resources,
		VerificationWindow: verifyWindow,
		StableFor:          stableFor,
	}
	if rec.Effect != nil {
		if card.StableFor == 0 {
			card.StableFor = rec.Effect.StableFor
		}
		for _, o := range rec.Effect.AllOf {
			if o.Window > card.VerificationWindow {
				card.VerificationWindow = o.Window
			}
		}
	}
	if desc != nil {
		card.SupportsRollback = desc.SupportsRollback
		card.CompensationAction = desc.Compensation
	}
	if rec.Preflight != nil {
		card.EvidenceRefs = append([]string(nil), rec.Preflight.EvidenceRefs...)
		if rec.Preflight.Preview != nil {
			cp := *rec.Preflight.Preview
			cp.Diffs = append([]FieldDiff(nil), rec.Preflight.Preview.Diffs...)
			card.Preview = &cp
		}
	}
	if card.Preview == nil {
		// Provide explicit local_computed fallback so UI never mistakes missing
		// server dry-run for provider-rehearsed validation.
		rollbackNote := "manual intervention required; automatic compensation disabled"
		if card.SupportsRollback && card.CompensationAction != "" {
			rollbackNote = "separate approved " + card.CompensationAction + " intent against pinned target UID/version"
		}
		card.Preview = &ChangePreview{
			Provenance:           PreviewLocalComputed,
			RollbackPrerequisite: rollbackNote,
		}
	}
	return card
}

func (rt *Runtime) ApprovalCard(rec Record, success *outcome.Spec) ApprovalCard {
	var desc *Descriptor
	if rt != nil && rt.Registry != nil {
		if ex, ok := rt.Registry.Lookup(rec.ActionName); ok && matchesExecutor(rec, ex) {
			d := ex.Descriptor()
			desc = &d
		}
	}
	var verifyWindow, stableFor cpkit.Duration
	if success != nil {
		stableFor = success.StableFor
		for _, o := range success.AllOf {
			if o.Window > verifyWindow {
				verifyWindow = o.Window
			}
		}
	}
	return BuildApprovalCard(rec, desc, verifyWindow, stableFor)
}
