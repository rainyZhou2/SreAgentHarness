package cognitive

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"go-sre-harness/internal/domain"
	gw "go-sre-harness/internal/gateway"
)

func TestFinalRequestBudgetProtectsDeniedActions(t *testing.T) {
	a := DefaultAssembler()
	a.MaxOutputTokens = 1024
	a.MaxObservationBytes = 16
	ep := gw.OpenAICompatibleEndpoint("tiny", 16000, 1024)
	g := gw.New(gw.RoutePolicy{Endpoints: []gw.Endpoint{ep}, Aliases: map[string][]string{"a": {ep.ID}}}, nil, nil, gw.Admission{}, nil)
	l := &LLM{Alias: "a", Gateway: g, Assembler: a}
	in := ReasoningInput{Goal: "check", ConversationDigest: strings.Repeat("x", 60000), Observations: []domain.Observation{{StepSeq: 2, Outcome: "rejected", Tool: "restart", Note: strings.Repeat("why ", 32) + "denied-final"}}}
	req, man, err := l.prepare(in, gw.Scope{})
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(req)
	if !strings.Contains(string(raw), "denied-final") || man.TokenEstimate != gw.EstimateTokens(req) || man.ContextWindow != ep.ContextWindow || len(man.Reductions) == 0 || len(man.SectionTokens) != 4 {
		t.Fatalf("manifest %+v", man)
	}
	in.Observations[0].Note = strings.Repeat("x", 60000)
	if _, _, err = l.prepare(in, gw.Scope{}); !errors.Is(err, ErrContextHandoff) {
		t.Fatalf("unsafe truncation: %v", err)
	}
}
