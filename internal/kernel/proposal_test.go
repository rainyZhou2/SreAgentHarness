package kernel_test

import (
	"encoding/json"
	"log/slog"
	"testing"

	"go-sre-harness/internal/artifact"
	"go-sre-harness/internal/cognitive"
	"go-sre-harness/internal/evidence"
	"go-sre-harness/internal/gateway"
	providerstub "go-sre-harness/internal/gateway/scripted"
	"go-sre-harness/internal/kernel"
)

func TestConclusionHandoff(t *testing.T) {
	provider := providerstub.New(func(req gateway.Request) (providerstub.Script, error) {
		args := json.RawMessage(`{"answer":"scale","intent":"task","reason_summary":"queue","hypotheses":[{"id":"h1","category":"root_cause","statement":"queue saturation","status":"UNVERIFIED","confidence_estimate":0.6}],"proposed_action":{"name":"deployment.scale","target":"deployment://prod/llama","args":{"replicas":6}}}`)
		return providerstub.Script{ToolCalls: []gateway.ToolCall{{Name: cognitive.ConclusionTool, Args: args}}}, nil
	})
	route := gateway.RoutePolicy{ID: "route", Version: 1, MaxAttempts: 1, Aliases: map[string][]string{"default": {"one"}}, Endpoints: []gateway.Endpoint{{ID: "one", ProviderID: provider.ID(), ModelID: "model", Capabilities: gateway.Capabilities{Tools: true, Streaming: true}, ContextWindow: 200000, MaxOutput: 16000}}}
	arts := artifact.NewMemory()
	agent := &cognitive.LLM{Alias: "default", Assembler: cognitive.DefaultAssembler(), Artifacts: arts, Gateway: gateway.New(route, gateway.NewMemLedger(), arts, gateway.Admission{}, slog.Default(), provider)}
	env := newLoopEnv(t, kernel.Config{}, agent, "", nil)
	run := env.drive(t, 4)
	b, err := json.Marshal(env.result(t, run))
	if err != nil {
		t.Fatal(err)
	}
	result := evidence.ParseResult(run.ID, "", string(run.Status), b)
	if len(result.Hypotheses) != 1 || result.Hypotheses[0].Category != evidence.CatRootCause {
		t.Errorf("hypotheses: %+v", result.Hypotheses)
	}
	var p struct {
		Name, Target string
		Args         struct{ Replicas int }
	}
	if json.Unmarshal(result.Proposed, &p) != nil || p.Name != "deployment.scale" || p.Target != "deployment://prod/llama" || p.Args.Replicas != 6 {
		t.Errorf("missing or changed proposal %s", result.Proposed)
	}
}
