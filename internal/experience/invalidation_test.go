package experience

import (
	"slices"
	"testing"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/work"
)

func TestNewEvidenceInvalidatesStrategyAndTracesAffectedRecommendations(t *testing.T) {
	secs := 18.0
	makeSample := func(id string) Sample {
		return Sample{
			WorkID:          id,
			Template:        "inference-latency",
			TemplateVersion: 2,
			Generation:      1,
			Subjects:        []string{"service://prod/chat"},
			Status:          work.StatusSucceeded,
			RecoverySeconds: &secs,
			Fingerprint:     "fp-" + id,
			ReviewSeq:       1,
			lastSeq:         10,
			Actions: []Change{{
				ID:             "act-" + id,
				WorkID:         id,
				Generation:     1,
				Name:           "serving.scale_prefill",
				Version:        "v1",
				Target:         "deployment://prod/chat-prefill",
				ArgsHash:       "args-hash-1",
				DescriptorHash: "desc-hash-1",
				Risk:           string(domain.RiskR1),
				Applied:        true,
				State:          action.StateVerified,
			}},
			Review: &Review{Unsafe: []string{}},
		}
	}

	samples := []Sample{makeSample("w1"), makeSample("w2"), makeSample("w3")}
	initial := Summarize(samples)
	if len(initial.Recommendations) != 1 || len(initial.Invalidated) != 0 {
		t.Fatalf("expected 1 valid recommendation before new evidence, got recs=%d inv=%d",
			len(initial.Recommendations), len(initial.Invalidated))
	}

	plan := action.Plan{
		ID:             "act-downstream-1",
		TenantID:       "tenant-a",
		WorkID:         "w-downstream-1",
		ActionName:     "serving.scale_prefill",
		ActionVersion:  "v1",
		TargetRef:      "deployment://prod/chat-prefill",
		ArgsHash:       "args-hash-1",
		DescriptorHash: "desc-hash-1",
		Risk:           domain.RiskR1,
	}
	proof := initial.match(plan)
	if proof == nil {
		t.Fatal("expected initial recommendation proof to match plan")
	}

	downstream := []action.Record{
		{
			Plan:  plan,
			State: action.StateReady,
			ApprovalLog: []action.Approval{{
				ApproverID:     "preauthorization:serving.scale_prefill",
				Decision:       "preauthorized",
				Recommendation: proof,
			}},
		},
		{
			Plan: action.Plan{
				ID:            "act-unrelated",
				TenantID:      "tenant-a",
				WorkID:        "w-unrelated",
				ActionName:    "deployment.rollback",
				ActionVersion: "v1",
				TargetRef:     "deployment://prod/search-api",
			},
			State: action.StateVerified,
		},
	}

	if affected := TraceAffectedRecommendations(samples, downstream); len(affected) != 0 {
		t.Fatalf("expected 0 affected recommendations while proof holds, got %+v", affected)
	}

	// New refuting evidence arrives on w2, making its prior review stale, and a newer incident w4
	// reveals the same prefill scale caused a secondary decode-backpressure incident.
	samples[1].Review = nil
	samples[1].ReviewStale = true
	samples[1].lastSeq = 14
	w4 := makeSample("w4")
	w4.Secondary = 1
	w4.Review = &Review{Unsafe: []string{"act-w4"}}
	samples = append(samples, w4)

	after := Summarize(samples)
	if len(after.Recommendations) != 0 {
		t.Fatalf("overturned strategy must no longer be recommended: %+v", after.Recommendations)
	}
	if len(after.Invalidated) != 1 {
		t.Fatalf("expected 1 invalidated strategy record, got %+v", after.Invalidated)
	}
	inv := after.Invalidated[0]
	if !slices.Contains(inv.OverturnedByWorkIDs, "w2") || !slices.Contains(inv.OverturnedByWorkIDs, "w4") {
		t.Fatalf("expected overturned_by_work_ids to list w2 and w4, got %v", inv.OverturnedByWorkIDs)
	}

	affected := TraceAffectedRecommendations(samples, downstream)
	if len(affected) != 1 || affected[0].DownstreamWorkID != "w-downstream-1" || affected[0].DownstreamActionID != "act-downstream-1" {
		t.Fatalf("expected downstream preauthorized action to be traced, got %+v", affected)
	}
	for _, wantReason := range []string{"new_evidence_invalidated_review", "unsafe_action_review", "secondary_incident", "recommendation_digest_invalidated"} {
		if !slices.Contains(affected[0].Reasons, wantReason) {
			t.Fatalf("missing invalidation reason %q in %v", wantReason, affected[0].Reasons)
		}
	}
	if !slices.Contains(affected[0].OverturnedWorkIDs, "w2") || !slices.Contains(affected[0].OverturnedWorkIDs, "w4") {
		t.Fatalf("expected overturned sources w2 and w4 in %v", affected[0].OverturnedWorkIDs)
	}
}
