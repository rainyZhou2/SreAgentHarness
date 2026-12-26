package gateway

import "testing"

func TestDecisionObject(t *testing.T) {
	type answer struct {
		Choice int `json:"choice"`
	}
	for _, input := range []string{`{"choice":1,"}`, `{"choice":1,"choice":2}`, `{"choice":1,"Choice":2}`, `{"choice":1,"extra":true}`, `{"choice":1}{}`, `null`, `[]`} {
		if v, err := DecodeDecision[answer](Response{FinishReason: "end_turn", Text: input}); err == nil || v.Choice != 0 {
			t.Fatalf("accepted %q", input)
		}
	}
	for _, res := range []Response{{FinishReason: "length", Text: `{"choice":1}`}, {FinishReason: "end_turn", Text: `{"choice":1}`, ToolCalls: []ToolCall{{Name: "other"}}}} {
		if _, err := DecodeDecision[answer](res); err == nil {
			t.Fatal("ambiguous response")
		}
	}
	v, err := DecodeDecision[answer](Response{FinishReason: "end_turn", Text: `{"choice":2}`})
	if err != nil || v.Choice != 2 {
		t.Fatal(v, err)
	}
}
