package api_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"

	"go-sre-harness/internal/api"
	"go-sre-harness/internal/cognitive"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/kernel"
	"go-sre-harness/internal/memory"
	"go-sre-harness/internal/policy"
	"go-sre-harness/internal/tools"
)

func TestReplacingReadArgumentsRetainsTurnApproval(t *testing.T) {
	f := newFixture(t, false)
	registry := tools.NewRegistry(&tools.Func{Desc: tools.Descriptor{Name: "demo.metrics", Version: "1", Risk: domain.RiskR0, TargetArg: "service", InputSchema: json.RawMessage(`{"type":"object","properties":{"service":{"type":"string"}},"required":["service"],"additionalProperties":false}`)}})
	gate := policy.Guarded(policy.Default())
	f.h = (&api.Server{Store: f.st, Artifacts: f.arts, Tools: registry, Policy: gate}).Handler()
	code, reply := f.do("alice", "operator", "POST", "/api/sessions/"+f.aliceSess+"/turns",
		`{"text":"diagnose service=checkout","tool_approval_mode":"ask"}`)
	if code != http.StatusAccepted {
		t.Fatalf("submit: %d %v", code, reply)
	}
	id := reply["turn"].(map[string]any)["run_id"].(string)
	retriever := &memory.Retriever{Store: f.st, Artifacts: f.arts, Embedder: memory.HashingEmbedder{Dims: 256}}
	worker := kernel.NewWorker(kernel.Config{ID: "test", Memory: retriever}, f.st, f.arts, &cognitive.Scripted{Fn: func(in cognitive.ReasoningInput) (domain.Decision, error) {
		return domain.Decision{SchemaVersion: 1, ContextSnapshotID: in.ContextSnapshotID, Kind: domain.DecisionTool, ReasonSummary: "Read metrics", Tool: &domain.ToolCall{Name: "demo.metrics", Args: json.RawMessage(`{"service":"checkout"}`)}}, nil
	}}, registry, gate, nil)
	ctx := context.Background()
	for _, step := range []domain.StepKind{domain.StepRetrieve, domain.StepReason} {
		if err := worker.ExecuteOne(ctx, id); err != nil {
			t.Fatalf("%s: %v", step, err)
		}
	}
	run, err := f.st.GetRun(ctx, "t1", id)
	if err != nil || run.Status != domain.RunWaitingApproval {
		t.Fatalf("run: %s %v", run.Status, err)
	}
	before, err := f.st.ListApprovals(ctx, "t1", id)
	if err != nil || len(before) != 1 || before[0].ToolName != "demo.metrics" {
		t.Fatalf("before: %+v %v", before, err)
	}
	body := fmt.Sprintf(`{"type":"replace_pending_input","expected_version":%d,"payload":{"step_id":%q,"args":{"service":"orders"}}}`, run.Version, before[0].StepID)
	code, reply = f.do("alice", "operator", "POST", "/api/runs/"+id+"/commands", body)
	if code != http.StatusAccepted {
		t.Fatalf("replace: %d %v", code, reply)
	}
	after, err := f.st.ListApprovals(ctx, "t1", id)
	if err != nil || len(after) != 2 || after[0].Status != "SUPERSEDED" || after[1].Status != "PENDING" ||
		after[1].Target != "orders" || after[1].ActionHash == before[0].ActionHash {
		t.Fatalf("after: %+v %v", after, err)
	}
}

func TestToolApprovalModePinnedToTurn(t *testing.T) {
	f := newFixture(t, false)
	if code, body := f.do("alice", "operator", "GET", "/api/whoami", ""); code != http.StatusOK || body["supports_tool_approval_mode"] != true || body["subject"] != "alice" {
		t.Fatalf("missing capability or identity: %d %v", code, body)
	}
	path := "/api/sessions/" + f.aliceSess + "/turns"
	if code, _ := f.do("alice", "operator", "POST", path, `{"text":"hello","tool_approval_mode":"skip"}`); code != http.StatusBadRequest {
		t.Fatalf("unrecognized mode returned %d", code)
	}
	if code, _ := f.do("alice", "viewer", "POST", path, `{"text":"hello","tool_approval_mode":"full"}`); code != http.StatusForbidden {
		t.Fatalf("viewer returned %d", code)
	}
	ctx := context.Background()
	var first string
	for _, tc := range []struct {
		id, mode string
		want     domain.ToolApprovalMode
	}{
		{"first", "ask", "ask"}, {"second", "full", "full"}, {"first", "full", "ask"}, {"legacy", "", ""},
	} {
		input := map[string]any{"client_request_id": tc.id, "text": "test", "context": map[string]any{"labels": map[string]string{"tool_approval_mode": "full"}}}
		if tc.mode != "" {
			input["tool_approval_mode"] = tc.mode
		}
		data, err := json.Marshal(input)
		if err != nil {
			t.Fatal(err)
		}
		code, body := f.do("alice", "operator", "POST", path, string(data))
		if code != http.StatusAccepted && code != http.StatusOK {
			t.Fatalf("turn: %d %v", code, body)
		}
		turn := body["turn"].(map[string]any)
		id := turn["run_id"].(string)
		if tc.id == "first" {
			if first != "" && (first != id || code != http.StatusOK) {
				t.Fatalf("replay created another run %s", id)
			}
			first = id
		}
		run, err := f.st.GetRun(ctx, "t1", id)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := f.arts.Get(ctx, "t1", run.GoalRef)
		if err != nil {
			t.Fatal(err)
		}
		var stored struct{ Context domain.GoalContext }
		if err := json.Unmarshal(raw, &stored); err != nil || stored.Context.ToolApprovalMode != tc.want {
			t.Fatalf("mode for %s: %q, %v", tc.id, stored.Context.ToolApprovalMode, err)
		}
	}
}
