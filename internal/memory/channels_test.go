package memory

import (
	"fmt"
	"slices"
	"testing"
)

func TestRerankingUsesReviewedChannelAndBoundsDelivery(t *testing.T) {
	rows := []Candidate{}
	for i := range 20 {
		id := fmt.Sprintf("m-%02d", i)
		rows = append(rows, Candidate{Memory: Memory{ID: id, TenantID: "t", Scope: "organization", Subject: id, Type: "semantic", Status: Verified, Trust: "T2", Sensitivity: "internal", Version: 1}, FTSRank: 1})
	}
	m := rows[0].Memory
	m.ID, m.Subject, m.Status, m.Type = "approved", "runbook", Approved, "procedural"
	m.Verification.SuccessCount = 10
	m.DecisionRef, m.OutcomeRef = "decision:1", "outcome:1"
	rows = append(rows, Candidate{Memory: m})
	r := Retriever{Store: candidateStore{rows}}
	got, err := r.Search(t.Context(), "t", "", "pending requests", nil, 99)
	if err != nil || len(got.Kept) > 8 || !slices.Contains(got.Branches[m.ID], "reviewed") || got.Kept[0].ID != m.ID {
		t.Fatalf("reviewed=%v kept=%d err=%v", got.Branches[m.ID], len(got.Kept), err)
	}
}
