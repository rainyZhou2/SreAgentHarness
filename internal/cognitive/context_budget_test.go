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

func TestManifestRecordsRenderedAndRemovedContext(t *testing.T) {
	a := DefaultAssembler()
	a.MaxOutputTokens, a.MaxObservationBytes = 1024, 5
	ep := gw.OpenAICompatibleEndpoint("tiny", 16000, 1024)
	g := gw.New(gw.RoutePolicy{Endpoints: []gw.Endpoint{ep}, Aliases: map[string][]string{"a": {ep.ID}}}, nil, nil, gw.Admission{}, nil)
	l := &LLM{Alias: "a", Gateway: g, Assembler: a}
	in := ReasoningInput{Goal: "check", ConversationDigest: strings.Repeat("x", 60000),
		Memories: []MemoryRef{{ID: "old", Version: 2}}, Summary: "earlier", CompactedBefore: 2,
		Observations: []domain.Observation{
			{StepSeq: 2, Part: 1, Outcome: "ok", Tool: "read", Content: json.RawMessage(`"中文"`)},
			{StepSeq: 2, Part: 2, Outcome: "rejected", Tool: "write", Note: "denied-final"},
		}}
	req, man, err := l.prepare(in, gw.Scope{})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(man)
	if err != nil {
		t.Fatal(err)
	}
	var view struct {
		Retention []struct {
			Ref      string
			Reason   string
			Kept     int
			Original int
		}
		CompactedBefore int64    `json:"compacted_before"`
		InitialTokens   int64    `json:"initial_tokens"`
		RemovedMemory   []string `json:"removed_memory"`
	}
	if err := json.Unmarshal(raw, &view); err != nil {
		t.Fatal(err)
	}
	if len(view.Retention) != 2 || view.Retention[0].Ref != "obs:step2.1" || view.Retention[0].Kept != 4 || view.Retention[0].Original != 8 || view.Retention[0].Reason != "observation_limit" || view.Retention[1].Reason != "protected" || view.Retention[1].Kept != view.Retention[1].Original || view.CompactedBefore != 2 || view.InitialTokens <= gw.EstimateTokens(req) || len(view.RemovedMemory) != 1 || len(man.MemoryRefs) != 0 || strings.Contains(string(raw), "denied-final") {
		t.Fatalf("missing or inaccurate retention record %s", raw)
	}
}
