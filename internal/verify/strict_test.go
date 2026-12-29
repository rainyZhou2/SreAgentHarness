package verify

import (
	"context"
	"testing"
)

type failedJudge struct{}

func (failedJudge) Judge(context.Context, string, []Claim, map[string]Evidence) ([]ClaimResult, string, error) {
	return nil, "lost", context.DeadlineExceeded
}

func TestJudgeMustCoverExactlyPendingClaims(t *testing.T) {
	claim := Claim{ID: "a", Kind: "hypothesis", Status: "VERIFIED", Supports: []string{"obs:step2"}}
	good := ClaimResult{ClaimID: "a", Kind: "hypothesis", Verdict: Supported, Reason: "direct observation"}
	other := good
	other.ClaimID = "other"
	invalid := good
	invalid.Verdict = "maybe"
	for name, j := range map[string]Judge{
		"missing": &fakeJudge{}, "duplicate": &fakeJudge{results: []ClaimResult{good, good}},
		"foreign": &fakeJudge{results: []ClaimResult{good, other}}, "invalid": &fakeJudge{results: []ClaimResult{invalid}}, "timeout": failedJudge{},
	} {
		t.Run(name, func(t *testing.T) {
			rep := (&Verifier{Judge: j}).Verify(t.Context(), "g", []Claim{claim}, ev, true)
			if rep.Verdict != Insufficient || rep.Error == "" || rep.Claims[0].Verdict != Insufficient {
				t.Fatalf("malformed verdict confirmed: %+v", rep)
			}
		})
	}
}

func TestJudgeCannotOverrideMissingCitation(t *testing.T) {
	j := &fakeJudge{results: []ClaimResult{{ClaimID: "a", Kind: "hypothesis", Verdict: Supported, Reason: "direct"}, {ClaimID: "b", Kind: "hypothesis", Verdict: Supported, Reason: "invented"}}}
	claims := []Claim{{ID: "a", Kind: "hypothesis", Status: "VERIFIED", Supports: []string{"obs:step2"}}, {ID: "b", Kind: "hypothesis", Status: "VERIFIED", Supports: []string{"obs:step4"}}}
	rep := (&Verifier{Judge: j}).Verify(t.Context(), "g", claims, ev, true)
	if rep.Verdict != Insufficient || rep.Claims[1].Verdict != Insufficient || rep.Claims[1].Checker != "rules" || rep.Error == "" {
		t.Fatalf("rule bypass: %+v", rep)
	}
}

func TestAllRequiredClaimsNeedEvidence(t *testing.T) {
	claims := []Claim{{ID: "one", Required: true, Kind: "hypothesis", Status: "VERIFIED", Supports: []string{"obs:step2"}}, {ID: "two", Required: true, Kind: "hypothesis", Status: "VERIFIED", Supports: []string{"obs:step4"}}}
	rep := (&Verifier{}).Verify(t.Context(), "goal", claims, ev, true)
	if rep.Verdict != Insufficient || rep.Claims[0].RuleVerdict != Supported || rep.Claims[1].RuleVerdict != Insufficient {
		t.Fatalf("required claims were not combined: %+v", rep)
	}
}
