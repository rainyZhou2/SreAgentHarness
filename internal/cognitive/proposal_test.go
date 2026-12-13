package cognitive

import (
	"encoding/json"
	"strings"
	"testing"

	gw "go-sre-harness/internal/gateway"
)

func TestConclusionProposalBoundary(t *testing.T) {
	for _, proposal := range []string{
		`{"name":"deployment.scale","target":"deployment://prod/app","args":[]}`,
		`{"name":"deployment.scale","args":{}}`,
		`{"name":"deployment.scale","target":"deployment://prod/app","args":{},"approved":true}`,
		`{"name":"deployment.scale","target":"deployment://prod/app","args":{"key":"` + strings.Repeat("x", 16384) + `"}}`,
	} {
		_, err := decisionFromResponse(gw.Response{ToolCalls: []gw.ToolCall{{Name: ConclusionTool, Args: json.RawMessage(`{"answer":"ok","reason_summary":"ok","proposed_action":` + proposal + `}`)}}})
		if err == nil {
			t.Error("invalid proposal accepted")
		}
	}
}
