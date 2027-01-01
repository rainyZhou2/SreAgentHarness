package kernel

import (
	"strings"
	"testing"

	gw "go-sre-harness/internal/gateway"
)

func TestCompactInstructionsSeparateRequiredRows(t *testing.T) {
	in := obsInput()
	in.Goal = "explain obs:step99"
	in.Observations[0].Tool = "metrics.read"
	g := &fakeGen{resp: gw.Response{Text: "unknown"}}
	if _, err := (&LLMCompactor{Gateway: g}).Compact(t.Context(), in); err != nil {
		t.Fatal(err)
	}
	text := g.last.Messages[0].Parts[0].Text
	instructions := text[strings.LastIndex(text, ">>>")+3:]
	if strings.Contains(instructions, "obs:step99") || strings.Contains(instructions, "(complete row)") {
		t.Fatal("user content escaped its data boundary")
	}
	if !strings.Contains(instructions, "obs:step3, obs:step5") {
		t.Fatalf("missing ordered observation index: %s", instructions)
	}
}
