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
	if strings.Contains(instructions, "obs:step99") {
		t.Fatal("user content escaped its data boundary")
	}
	for _, ref := range []string{"obs:step3", "obs:step5"} {
		if !strings.Contains(instructions, "\n"+ref+" ") {
			t.Fatalf("missing separate record instruction for %s: %s", ref, instructions)
		}
	}
}
