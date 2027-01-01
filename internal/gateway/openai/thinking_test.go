package openai

import (
	"encoding/json"
	"testing"

	gw "go-sre-harness/internal/gateway"
)

func TestOptionalThinkingMode(t *testing.T) {
	for _, disabled := range []bool{false, true} {
		p := New(Config{DisableThinking: disabled})
		b, err := p.body(gw.Endpoint{ModelID: "sample"}, gw.Request{})
		if err != nil {
			t.Fatal(err)
		}
		var wire struct{ Thinking *struct{ Type string } }
		if err = json.Unmarshal(b, &wire); err != nil {
			t.Fatal(err)
		}
		if !disabled && wire.Thinking != nil || disabled && (wire.Thinking == nil || wire.Thinking.Type != "disabled") {
			t.Fatalf("disabled=%t: %s", disabled, b)
		}
	}
}

func TestGreedySamplingDoesNotForceJSON(t *testing.T) {
	for _, tt := range []struct{ greedy, completion, want bool }{
		{true, false, true}, {false, false, false}, {true, true, false},
	} {
		p := New(Config{UseMaxCompletionTokens: tt.completion})
		b, err := p.body(gw.Endpoint{ModelID: "model"}, gw.Request{Greedy: tt.greedy})
		if err != nil {
			t.Fatal(err)
		}
		var wire map[string]json.RawMessage
		if err := json.Unmarshal(b, &wire); err != nil || (wire["temperature"] != nil) != tt.want ||
			tt.want && string(wire["temperature"]) != "0" || wire["response_format"] != nil {
			t.Fatalf("request %+v: %s, %v", tt, b, err)
		}
	}
}
