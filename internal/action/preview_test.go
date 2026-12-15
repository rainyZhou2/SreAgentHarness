package action

import (
	"encoding/json"
	"testing"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
)

func TestApprovalCardPinsDiffProvenanceAndInvalidatesOnDrift(t *testing.T) {
	t0 := time.Date(2026, 12, 13, 15, 0, 0, 0, time.UTC)
	desc := Descriptor{
		Name:             "deployment.rollback",
		Version:          "1",
		ResourceKinds:    []string{"deployment"},
		Risk:             domain.RiskR2,
		IdempotencyMode:  IdemQueryBeforeRetry,
		SupportsRollback: true,
		Compensation:     "deployment.rollback",
	}

	p := Plan{
		ID:             "act-1",
		TenantID:       "tenant-a",
		WorkID:         "work-1",
		Generation:     1,
		ActionName:     "deployment.rollback",
		ActionVersion:  "1",
		TargetRef:      "deployment://prod/search",
		TargetIdentity: (ResourceIdentity{Ref: "deployment://prod/search", UID: "uid-search-1", Provider: "kubernetes"}).Digest(),
		TargetUID:      "uid-search-1",
		TargetVersion:  "7",
		Args:           json.RawMessage(`{"to_image":"search:v1"}`),
		Risk:           domain.RiskR2,
		BlastRadius:    "single_deployment",
		PolicyVersion:  "policy-v1",
		ExpiresAt:      t0.Add(30 * time.Minute),
		Approvals:      1,
		DescriptorHash: desc.ContractHash(),
	}
	p.Seal()
	origHash := p.IntentHash

	rec := Record{
		Plan:  p,
		State: StateWaitingApproval,
		Preflight: &PreflightResult{
			Allowed:       true,
			TargetVersion: "7",
			EvidenceRefs:  []string{"deployment://prod/search#revision=8&to=search:v1"},
			Preview: &ChangePreview{
				Provenance: PreviewServerDryRun,
				Diffs: []FieldDiff{
					{Field: "spec.template.spec.containers[app].image", Before: "search:v2", After: "search:v1"},
				},
				EstimatedImpact:      "rolling update across 6 replica(s)",
				RollbackPrerequisite: "separate approved deployment.rollback intent against new generation",
			},
		},
	}

	card := BuildApprovalCard(rec, &desc, cpkit.Duration(10*time.Minute), cpkit.Duration(5*time.Minute))
	if card.Preview == nil || card.Preview.Provenance != PreviewServerDryRun || len(card.Preview.Diffs) != 1 {
		t.Fatalf("expected server_dry_run preview diff, got %+v", card.Preview)
	}
	if card.Preview.Diffs[0].Before != "search:v2" || card.Preview.Diffs[0].After != "search:v1" {
		t.Fatalf("diff mismatch: %+v", card.Preview.Diffs[0])
	}
	if card.TargetUID != "uid-search-1" || card.TargetVersion != "7" || card.IntentHash != origHash ||
		card.VerificationWindow != cpkit.Duration(10*time.Minute) || card.StableFor != cpkit.Duration(5*time.Minute) {
		t.Fatalf("approval card missing pinned condition: %+v", card)
	}

	// Fallback provenance when executor has no server dry-run preview must be explicitly local_computed.
	recNoPreview := rec
	recNoPreview.Preflight = &PreflightResult{Allowed: true}
	localCard := BuildApprovalCard(recNoPreview, &desc, 0, 0)
	if localCard.Preview == nil || localCard.Preview.Provenance != PreviewLocalComputed {
		t.Fatalf("missing preview must explicitly mark local_computed: %+v", localCard.Preview)
	}

	// Modifying any protected condition after preview/approval (target version, UID, args, policy version)
	// MUST alter IntentHash and invalidate prior approvals (§4.4 / §9.1 #6).
	for name, mutate := range map[string]func(*Plan){
		"target_version": func(x *Plan) { x.TargetVersion = "8" },
		"target_uid": func(x *Plan) {
			x.TargetUID = "uid-search-recreated"
			x.TargetIdentity = (ResourceIdentity{Ref: x.TargetRef, UID: x.TargetUID, Provider: "kubernetes"}).Digest()
		},
		"args":           func(x *Plan) { x.Args = json.RawMessage(`{"to_image":"search:v0"}`) },
		"policy_version": func(x *Plan) { x.PolicyVersion = "policy-v2" },
	} {
		drifted := p
		mutate(&drifted)
		drifted.Seal()
		if drifted.IntentHash == origHash {
			t.Fatalf("mutating %s did not invalidate IntentHash", name)
		}
	}
}
