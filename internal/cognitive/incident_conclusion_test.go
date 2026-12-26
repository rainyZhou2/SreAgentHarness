package cognitive

import (
	"encoding/json"
	"strings"
	"testing"

	"go-sre-harness/internal/domain"
	gw "go-sre-harness/internal/gateway"
	"go-sre-harness/internal/tools"
)

func TestIncidentRequiresExplicitConclusion(t *testing.T) {
	in := ReasoningInput{Time: &domain.GoalContext{Source: "work:incident", ReadOnly: true}, HasToolSteps: true, StepSeq: 7}
	req, _ := DefaultAssembler().Build(in, "live")
	last := req.Messages[len(req.Messages)-1].Parts
	if !strings.Contains(last[len(last)-1].Text, "plain text") {
		t.Error("missing response contract")
	}
	progress := gw.Response{Text: "[step 7] I checked the deployment."}
	if _, err := in.parseDecision(progress); err == nil || !strings.Contains(err.Error(), ConclusionTool) {
		t.Fatalf("progress treated as a conclusion: %v", err)
	}
	for _, tc := range []struct {
		name, args string
		kind       domain.DecisionKind
	}{
		{"k8s.describe", `{"kind":"deployment","namespace":"test","name":"cart"}`, domain.DecisionTool},
		{ConclusionTool, `{"intent":"task","answer":"insufficient evidence","reason_summary":"no traces available"}`, domain.DecisionFinal},
	} {
		d, err := in.parseDecision(gw.Response{ToolCalls: []gw.ToolCall{{Name: tc.name, Args: json.RawMessage(tc.args)}}})
		if err != nil || d.Kind != tc.kind || d.ProposedAction != nil {
			t.Fatalf("%s: %+v, %v", tc.name, d, err)
		}
	}
	for _, gc := range []*domain.GoalContext{nil, {Source: "work:request", ReadOnly: true}, {Source: "chat"}} {
		d, err := (ReasoningInput{Time: gc}).parseDecision(progress)
		if err != nil || d.Answer != progress.Text {
			t.Fatalf("text regression for %+v: %+v, %v", gc, d, err)
		}
	}
}

func TestIncidentReservesRoomForConclusion(t *testing.T) {
	in := ReasoningInput{Time: &domain.GoalContext{Source: "work:incident", ReadOnly: true}, MaxSteps: 16, StepSeq: 14, Tools: []tools.Descriptor{{Name: "k8s.describe"}}}
	req, _ := DefaultAssembler().Build(in, "live")
	if len(req.Tools) != 1 || req.Tools[0].Name != ConclusionTool {
		t.Errorf("exposed %d tools at the conclusion boundary", len(req.Tools))
	}
	call := gw.Response{ToolCalls: []gw.ToolCall{{Name: "k8s.describe", Args: json.RawMessage(`{}`)}}}
	if _, err := in.parseDecision(call); err == nil {
		t.Error("accepted an extra read with no room to conclude")
	}
	in.StepSeq = 13
	req, _ = DefaultAssembler().Build(in, "live")
	if len(req.Tools) != 2 {
		t.Errorf("hid reads too early: %v", req.Tools)
	}
}

func TestProposalRequiresConclusionOutsideIncident(t *testing.T) {
	in := ReasoningInput{Time: &domain.GoalContext{Source: "work:request", ReadOnly: true, Labels: map[string]string{"work_proposal": "required"}}, StepSeq: 10, MaxSteps: 12, Tools: []tools.Descriptor{{Name: "inspect"}}}
	req, _ := DefaultAssembler().Build(in, "live")
	if len(req.Tools) != 1 || req.Tools[0].Name != ConclusionTool {
		t.Error("did not reserve final step")
	}
	if _, err := in.parseDecision(gw.Response{Text: "Looking up configuration."}); err == nil {
		t.Fatal("accepted progress note")
	}
	in.Time.Source = "api"
	if in.requiresConclusion() {
		t.Fatal("non-work behavior changed")
	}
}

func TestConclusionCannotHideAnAction(t *testing.T) {
	c := gw.ToolCall{Name: ConclusionTool, Args: json.RawMessage(`{"intent":"task","answer":"done","proposed_action":{},"Proposed_Action":null}`)}
	if _, err := decisionFromResponse(gw.Response{ToolCalls: []gw.ToolCall{c}}); err == nil {
		t.Fatal("duplicate proposal")
	}
	c.Args = json.RawMessage(`{"intent":"task","answer":"done","proposed_action":{"name":"scale","target":"deployment://ns/api","args":{"replicas":4}}}`)
	if _, err := decisionFromResponse(gw.Response{ToolCalls: []gw.ToolCall{c, c}}); err == nil {
		t.Fatal("multiple conclusions")
	}
}
