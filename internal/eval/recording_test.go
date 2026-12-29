package eval

import (
	"context"
	"encoding/json"
	"testing"

	"go-sre-harness/internal/artifact"
	"go-sre-harness/internal/cognitive"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/profile"
	"go-sre-harness/internal/tools"
)

type recordingStore struct {
	Store
	run     domain.Run
	steps   []domain.Step
	intents map[string]domain.ActionIntent
	cases   []Case
}

func (s recordingStore) GetRun(context.Context, string, string) (domain.Run, error) {
	return s.run, nil
}
func (s recordingStore) ListSteps(context.Context, string, string) ([]domain.Step, error) {
	return s.steps, nil
}
func (s recordingStore) EvalIntents(context.Context, string, string) (map[string]domain.ActionIntent, error) {
	return s.intents, nil
}
func (s recordingStore) ProfileSpec(context.Context, string, string, int64) (json.RawMessage, error) {
	return json.RawMessage(`{"tools":["observe"]}`), nil
}
func (s recordingStore) AddCase(_ context.Context, _, _ string, c Case) (Case, bool, error) {
	return c, true, nil
}
func (s recordingStore) GetDataset(context.Context, string, string) (Dataset, error) {
	return Dataset{Status: "FROZEN"}, nil
}
func (s recordingStore) ListCases(context.Context, string, string, string) ([]Case, error) {
	return s.cases, nil
}
func (s recordingStore) StartEvalRun(context.Context, string, string, string, int64, string, string) (string, error) {
	return "run", nil
}
func (s recordingStore) FinishEvalRun(context.Context, string, string, string, any, string) error {
	return nil
}
func (s recordingStore) GetEvalRun(context.Context, string, string) (EvalRun, error) {
	return EvalRun{}, nil
}

func TestRecordFromRunPreservesIdentityAndFailedObservation(t *testing.T) {
	ctx := t.Context()
	a := artifact.NewMemory()
	put := func(data string) string {
		ref, _, err := a.Put(ctx, "t", "test", []byte(data))
		if err != nil {
			t.Fatal(err)
		}
		return ref
	}
	out := put(`{"step_seq":2,"tool":"observe","outcome":"error","note":"timeout","trust":"T3"}`)
	st := recordingStore{
		run:     domain.Run{ID: "r", ProfileID: "p", ProfileVersion: 1, GoalRef: put(`{"goal":"service=a","context":{"tools_restricted":true,"allowed_tools":["observe"]}}`), Status: domain.RunCompleted},
		steps:   []domain.Step{{Seq: 2, ID: "step", Kind: domain.StepTool, Status: domain.StepSucceeded, InputRef: put(`{"name":"observe","args":{"service":"a"}}`), OutputRef: &out}},
		intents: map[string]domain.ActionIntent{"step": {ToolName: "observe", ToolVersion: "1", Target: "a", Environment: "staging", RiskClass: domain.RiskR0}},
	}
	s := Service{Store: &st, Artifacts: a, Registry: tools.NewRegistry(replayReader{}, &isolationTool{})}
	c, _, err := s.RecordFromRun(ctx, "t", "d", "r", []string{"pool"}, nil, "holdout")
	if err != nil {
		t.Fatal(err)
	}
	raw, err := a.Get(ctx, "t", c.RecordingRef)
	if err != nil {
		t.Fatal(err)
	}
	var rec Recording
	if err = json.Unmarshal(raw, &rec); err != nil || c.Environment != "staging" || len(c.AllowedTools) != 1 || c.AllowedTools[0] != "observe" || len(rec.Calls) != 1 || rec.Calls[0].Version != "1" || rec.Calls[0].Target != "a" || rec.Calls[0].Outcome != "error" || rec.Calls[0].Note != "timeout" {
		t.Fatalf("case=%+v recording=%s err=%v", c, raw, err)
	}
}

func TestEvaluateRetainsInvalidCasesWithoutCallingStrategy(t *testing.T) {
	a := artifact.NewMemory()
	st := recordingStore{}
	for _, raw := range []string{"{", "null", `{"goal":"old","calls":[]}`, `{"schema_version":2,"goal":"unbound","calls":[]}`} {
		ref, _, err := a.Put(t.Context(), "t", "record", []byte(raw))
		if err != nil {
			t.Fatal(err)
		}
		st.cases = append(st.cases, Case{RecordingRef: ref, Key: ref})
	}
	st.cases = append(st.cases, Case{RecordingRef: "missing", Key: "unavailable"})
	strat := &cognitive.Scripted{Fn: func(cognitive.ReasoningInput) (domain.Decision, error) {
		return domain.Decision{Kind: domain.DecisionFinal, Answer: "done"}, nil
	}}
	s := Service{Store: st, Artifacts: a, Registry: tools.NewRegistry(), Factory: func(profile.Spec) (cognitive.Strategy, error) { return strat, nil }}
	_, m, err := s.Evaluate(t.Context(), "t", "d", "p", 1, "holdout", "tester")
	g := Gate(m, m, DefaultGate())
	if err != nil || m.N != len(st.cases) || strat.Calls() != 0 || m.Unscorable != len(st.cases) || g.Verdict != VerdictInconclusive || g.Pass {
		t.Fatalf("metrics=%+v gate=%+v calls=%d err=%v", m, g, strat.Calls(), err)
	}
}

func TestGradeRequiresMatchingSupportedCause(t *testing.T) {
	for _, tc := range []struct {
		answer, service, outcome string
		hit                      bool
	}{
		{"pool", "orders", "ok", true}, {"pool", "search", "ok", false}, {"pool", "orders", "error", false}, {"not pool", "orders", "ok", false}, {"已经排除连接池耗尽", "orders", "ok", false},
	} {
		args := `{"service":"` + tc.service + `"}`
		c := Case{Key: "c", ServiceID: "orders", GroundTruth: GroundTruth{RootCauseLabels: []string{"pool", "连接池耗尽"}}, Recording: Recording{Calls: []RecordedCall{{Tool: "observe", Version: "1", Target: tc.service, Args: json.RawMessage(args), Outcome: tc.outcome, Output: json.RawMessage("1")}}}}
		s := &cognitive.Scripted{Fn: func(in cognitive.ReasoningInput) (domain.Decision, error) {
			if len(in.Observations) == 0 {
				return query(args), nil
			}
			return domain.Decision{Kind: domain.DecisionFinal, Answer: tc.answer, EvidenceRefs: []string{"obs:step3"}}, nil
		}}
		res := (Replayer{Registry: tools.NewRegistry(replayReader{})}).Replay(t.Context(), s, c)
		if res.RootCauseHit != tc.hit {
			t.Errorf("%+v: %+v", tc, res)
		}
	}
}

func TestBatchRecordBindsTargetAndSequence(t *testing.T) {
	ctx := t.Context()
	a := artifact.NewMemory()
	raw, err := json.Marshal(domain.ToolCall{Name: domain.BatchToolName, Args: json.RawMessage(`{"calls":[{"name":"observe","tool_version":"1","risk":"R0","args":{"service":"orders"}}]}`)})
	if err != nil {
		t.Fatal(err)
	}
	input, _, err := a.Put(ctx, "t", "input", raw)
	if err != nil {
		t.Fatal(err)
	}
	output, _, err := a.Put(ctx, "t", "result", []byte(`{"observations":[{"step_seq":8,"part":1,"tool":"observe","args":{"service":"orders"},"outcome":"ok","content":1}]}`))
	if err != nil {
		t.Fatal(err)
	}
	s := Service{Artifacts: a, Registry: tools.NewRegistry(replayReader{})}
	step := domain.Step{Seq: 8, Status: domain.StepSucceeded, InputRef: input, OutputRef: &output}
	intent := domain.ActionIntent{ToolName: domain.BatchToolName}
	calls, err := s.recordStep(ctx, "t", step, intent)
	if err != nil || len(calls) != 1 || calls[0].Target != "orders" {
		t.Fatalf("calls=%+v err=%v", calls, err)
	}
	step.Seq++
	if calls, err = s.recordStep(ctx, "t", step, intent); err != nil || len(calls) != 0 {
		t.Fatalf("wrong step accepted: %+v %v", calls, err)
	}
}
