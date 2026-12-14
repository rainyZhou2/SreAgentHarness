package runbook

import (
	"strings"
	"testing"
	"time"
)

func TestRecallExcludesExpiredRevokedCrossTenantAndUnauthorizedEntries(t *testing.T) {
	now := time.Date(2026, 12, 14, 2, 0, 0, 0, time.UTC)
	future := now.Add(24 * time.Hour)
	past := now.Add(-time.Hour)
	reviewed := []Approval{{Approver: "sre-lead", At: now.Add(-2 * time.Hour)}}

	valid := Runbook{
		TenantID:   "tenant-a",
		Status:     Active,
		Approvals:  reviewed,
		Executions: 5,
		Successes:  5,
		UpdatedAt:  now.Add(-2 * time.Hour),
		Spec: Spec{
			ID:                 "inference.prefill-scale",
			Version:            2,
			Owner:              "ai-sre",
			Redacted:           true,
			FaultFingerprints:  []string{"fp:ttft_uncached_spike"},
			EffectiveQueries:   []string{"sum(rate(sglang_cache_miss_tokens_total[5m]))"},
			Counterexamples:    []string{"Do not scale prefill when decode KV occupancy exceeds 92%"},
			VersionConstraints: []string{"sglang>=0.4.1", "kubernetes>=1.29"},
			ExpiresAt:          &future,
			AppliesTo: AppliesTo{
				Services:     []string{"service://prod/chat"},
				AlertTypes:   []string{"inference.ttft_breach"},
				Environments: []string{"prod"},
			},
			Lifecycle: Lifecycle{TemplateID: "inference-latency"},
		},
	}
	if err := valid.Spec.Normalize(); err != nil {
		t.Fatalf("normalize valid runbook: %v", err)
	}

	expired := valid
	expired.ID = "inference.expired"
	expired.ExpiresAt = &past

	revoked := valid
	revoked.ID = "inference.revoked"
	revoked.Status = Revoked
	revoked.RevokedReason = "overturned by postmortem INC-204"

	crossTenant := valid
	crossTenant.ID = "inference.other-tenant"
	crossTenant.TenantID = "tenant-b"

	unreviewed := valid
	unreviewed.ID = "inference.unreviewed"
	unreviewed.Approvals = nil

	wrongVersion := valid
	wrongVersion.ID = "inference.old-version"
	wrongVersion.VersionConstraints = []string{"sglang<0.4.0"}

	otherScope := valid
	otherScope.ID = "inference.restricted-svc"
	otherScope.AppliesTo.Services = []string{"service://prod/billing"}

	all := []Runbook{expired, revoked, crossTenant, unreviewed, wrongVersion, otherScope, valid}
	recalled := Recall(all, RecallQuery{
		TenantID:        "tenant-a",
		Subject:         "service://prod/chat",
		AlertType:       "inference.ttft_breach",
		Environment:     "prod",
		Fingerprint:     "fp:ttft_uncached_spike",
		Versions:        map[string]string{"sglang": "v0.4.2", "kubernetes": "1.30.1"},
		StrictVersions:  true,
		RequireReviewed: true,
		AllowsResource: func(ref string) bool {
			return ref == "service://prod/chat"
		},
		Now: now,
	})
	if len(recalled) != 1 || recalled[0].ID != "inference.prefill-scale" {
		t.Fatalf("expected only valid reviewed tenant-a runbook recalled, got %+v", recalled)
	}
	if probs := revoked.Problems("", now); len(probs) == 0 || !strings.Contains(probs[0], "REVOKED: overturned by postmortem INC-204") {
		t.Fatalf("expected revoked problem explanation, got %v", probs)
	}
}

func TestNormalizeRejectsUnredactedOrSecretBearingRunbookKnowledge(t *testing.T) {
	base := Spec{
		ID:        "search.rollback",
		Version:   1,
		Owner:     "search-sre",
		Lifecycle: Lifecycle{TemplateID: "service-release-incident"},
	}

	unmarked := base
	unmarked.FaultFingerprints = []string{"fp:ranking_timeout"}
	if err := unmarked.Normalize(); err == nil || !strings.Contains(err.Error(), "redacted=true") {
		t.Fatalf("expected unredacted fingerprint rejection, got %v", err)
	}

	leaked := base
	leaked.Redacted = true
	leaked.EffectiveQueries = []string{"curl -H 'Authorization: Bearer eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9' https://internal"}
	if err := leaked.Normalize(); err == nil || !strings.Contains(err.Error(), "unredacted secret") {
		t.Fatalf("expected secret leak rejection, got %v", err)
	}
}
