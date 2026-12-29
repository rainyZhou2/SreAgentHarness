package kernel_test

import (
	"encoding/json"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go-sre-harness/internal/cognitive"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/kernel"
	"go-sre-harness/internal/tools"
)

func TestLoaderRespectsAssignment(t *testing.T) {
	agent := &scripted{decide: func(n int, in cognitive.ReasoningInput) (domain.Decision, error) {
		if n == 0 {
			return toolDecision(kernel.LoadToolsName, `{"names":["misc.tool02","misc.tool09","absent"]}`), nil
		}
		var report struct {
			Loaded  []string
			Unknown []string
		}
		if len(in.Observations) != 1 || json.Unmarshal(in.Observations[0].Content, &report) != nil || strings.Join(report.Loaded, ",") != "misc.tool02" || strings.Join(report.Unknown, ",") != "misc.tool09,absent" {
			t.Errorf("unauthorized name distinguishable from absent: %+v", report)
		}
		return finalDecision("done"), nil
	}}
	gc := &domain.GoalContext{ToolsRestricted: true, AllowedTools: []string{"misc.tool00", "misc.tool01", "misc.tool02"}}
	env := newLoopEnvFull(t, kernel.Config{ToolTopK: 2}, agent, "", nil, true, gc, manyTools(10)...)
	env.drive(t, 3)
}

type windowProbe struct{ fixedTool }

func (p windowProbe) Descriptor() tools.Descriptor {
	d := p.fixedTool.Descriptor()
	d.TimeArgs = &tools.TimeArgs{End: "end", Format: "unix"}
	return d
}
func TestDefaultTimeDedupPreservesIDs(t *testing.T) {
	var calls int32
	agent := &scripted{decide: func(n int, in cognitive.ReasoningInput) (domain.Decision, error) {
		if n < 3 {
			return toolDecision("window.read", `{"id":9007199254740993}`, domain.ToolCall{Name: "window.read", Args: json.RawMessage(`{"end":100,"id":9007199254740993}`)}), nil
		}
		if !strings.Contains(string(in.Observations[0].Args), "9007199254740993") {
			t.Error("large target id changed during time fill")
		}
		return finalDecision("done"), nil
	}}
	gc := &domain.GoalContext{ReceivedAt: time.Unix(100, 0)}
	env := newLoopEnvFull(t, kernel.Config{}, agent, "", nil, false, gc, windowProbe{fixedTool{name: "window.read", calls: &calls, out: "echo"}})
	env.drive(t, 8)
	if calls != 2 {
		t.Errorf("got %d calls, want original and one repeat", calls)
	}
}

type paidProbe struct{ fixedTool }

func (p paidProbe) Descriptor() tools.Descriptor {
	d := p.fixedTool.Descriptor()
	d.Labels = map[string]string{"cost_micros": "100"}
	return d
}

func TestSpeculativeReadBudget(t *testing.T) {
	var free, paid int32
	agent := &scripted{decide: func(n int, in cognitive.ReasoningInput) (domain.Decision, error) {
		if in.OnToolCall == nil {
			t.Fatal("missing callback")
		}
		in.OnToolCall("paid.read", json.RawMessage(`{}`))
		for i := 0; i < 10; i++ {
			in.OnToolCall("free.read", json.RawMessage(fmt.Sprintf(`{"n":%d}`, i)))
		}
		return finalDecision("done"), nil
	}}
	env := newLoopEnv(t, kernel.Config{SpeculativeTools: true, MaxParallelTools: 2}, agent, "", nil, fixedTool{name: "free.read", calls: &free, out: "{}"}, paidProbe{fixedTool{name: "paid.read", calls: &paid, out: "{}"}})
	env.drive(t, 1)
	if atomic.LoadInt32(&paid) > 0 || atomic.LoadInt32(&free) > 2 {
		t.Errorf("free=%d paid=%d", atomic.LoadInt32(&free), atomic.LoadInt32(&paid))
	}
}
