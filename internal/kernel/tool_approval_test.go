package kernel_test

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"

	"go-sre-harness/internal/cognitive"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/kernel"
)

func TestToolApprovalBeforeDispatch(t *testing.T) {
	for _, tc := range []struct {
		mode domain.ToolApprovalMode
		name string
		wait bool
	}{
		{"ask", "metrics.read", true},
		{"auto", "metrics.read", false},
		{"auto", "web.fetch", true},
		{"full", "web.fetch", false},
	} {
		t.Run(string(tc.mode)+"/"+tc.name, func(t *testing.T) {
			var calls int32
			agent := &scripted{decide: func(n int, in cognitive.ReasoningInput) (domain.Decision, error) {
				if n > 0 {
					return finalDecision("done"), nil
				}
				if in.OnToolCall != nil {
					in.OnToolCall(tc.name, json.RawMessage(`{}`))
				}
				return toolDecision(tc.name, `{}`), nil
			}}
			env := newLoopEnvFull(t, kernel.Config{SpeculativeTools: true}, agent, "", nil, false, &domain.GoalContext{ToolApprovalMode: tc.mode}, fixedTool{name: tc.name, out: `{}`, calls: &calls})
			run := env.drive(t, 1)
			ctx := context.Background()
			list, err := env.st.ListApprovals(ctx, "t1", run.ID)
			if err != nil {
				t.Fatal(err)
			}
			if tc.wait {
				if run.Status != domain.RunWaitingApproval || len(list) != 1 || list[0].Status != "PENDING" || atomic.LoadInt32(&calls) != 0 {
					t.Fatalf("before approval: %s, %+v, calls %d", run.Status, list, atomic.LoadInt32(&calls))
				}
				payload, _ := json.Marshal(map[string]string{"approval_request_id": list[0].ID, "action_hash": list[0].ActionHash})
				req := domain.CommandRequest{Type: domain.CmdApproveTool, ActorID: "reviewer", ExpectedVersion: &run.Version, Payload: payload, IdempotencyKey: "approval"}
				if _, err = env.st.ApplyCommand(ctx, "t1", run.ID, req); err != nil {
					t.Fatal(err)
				}
				if _, err = env.st.ApplyCommand(ctx, "t1", run.ID, req); err != nil {
					t.Fatal(err)
				}
			} else if len(list) != 0 {
				t.Fatalf("unexpected approval: %+v", list)
			}
			if r := env.drive(t, 5); r.Status != domain.RunCompleted || atomic.LoadInt32(&calls) != 1 {
				t.Fatalf("after dispatch: %s, calls %d", r.Status, atomic.LoadInt32(&calls))
			}
		})
	}
}

func TestAutoDoesNotBatchExternalRead(t *testing.T) {
	var external, metrics int32
	agent := &scripted{decide: func(n int, _ cognitive.ReasoningInput) (domain.Decision, error) {
		if n == 0 {
			return toolDecision("metrics.read", `{}`, domain.ToolCall{Name: "web.fetch", Args: json.RawMessage(`{}`)}), nil
		}
		return finalDecision("done"), nil
	}}
	env := newLoopEnvFull(t, kernel.Config{}, agent, "", nil, false, &domain.GoalContext{ToolApprovalMode: domain.ToolApprovalAuto},
		fixedTool{name: "metrics.read", out: `{}`, calls: &metrics}, fixedTool{name: "web.fetch", out: `{}`, calls: &external})
	if r := env.drive(t, 5); r.Status != domain.RunCompleted || metrics != 1 || external != 0 {
		t.Fatalf("batch %s, metrics=%d external=%d", r.Status, metrics, external)
	}
}
