package flow

import (
	"encoding/json"
	"strings"
	"testing"
)

const earlyGraph = `{"entry":"collect","inputs":[{"name":"service"}],"nodes":[
{"id":"collect","type":"parallel","branches":["queue","gpu","history"],"input_refs":["inputs.service.uid"],"budget":{"max_input_tokens":6000,"deadline_ms":12000},"branch_quorum":{"policy":"n_of_m","n":2,"required_branches":["queue","gpu"],"completion":"early_read_only"},"next":[{"to":"collect_join"}]},
{"id":"queue","type":"tool","tool":"queue.read","args":{"uid":"${input.service.uid}"}},
{"id":"gpu","type":"agent","role":"gpu","budget":{"max_input_tokens":4000}},
{"id":"history","type":"agent","role":"archive"},
{"id":"collect_join","type":"join","wait":["collect"],"next":[{"to":"end"}]},
{"id":"end","type":"end","output":"${nodes.collect_join.output}"}]}`

func startEarlyGraph(t *testing.T) (Spec, *State) {
	t.Helper()
	spec, _, _, err := Compile([]byte(earlyGraph), CompileOptions{})
	if err != nil {
		t.Fatal(err)
	}
	st, err := NewState(spec, map[string]any{"service": map[string]any{"uid": "abc", "private": "secret"}, "private": "secret"}, 0)
	if err != nil {
		t.Fatal(err)
	}
	a, err := Step(spec, st, nil)
	if err != nil || a.Kind != ActionParallel || len(a.Children) != 3 {
		t.Fatal(a, err)
	}
	for _, c := range a.Children {
		b, _ := json.Marshal(c.Input)
		if string(b) != `{"inputs":{"service":{"uid":"abc"}}}` {
			t.Fatalf("projected data leaked: %s", b)
		}
	}
	return spec, st
}

func TestEarlyQuorumSurvivesRestartAndLateResults(t *testing.T) {
	spec, st := startEarlyGraph(t)
	ok := NodeResult{Attempt: 1, Status: "SUCCEEDED", Output: "ok"}
	a, err := Step(spec, st, map[string]NodeResult{"queue": ok, "gpu": ok})
	if err != nil || a.Kind != ActionComplete || st.Nodes["history"].Status != NodeSkipped {
		t.Fatalf("%+v %+v %v", a, st, err)
	}
	before, _ := json.Marshal(st)
	if strings.Contains(string(mustOutput(a.Output)), "history") {
		t.Fatal("unadopted branch in output")
	}
	for i := 0; i < 100; i++ {
		var replay State
		if err := json.Unmarshal(before, &replay); err != nil {
			t.Fatal(err)
		}
		a, err = Step(spec, &replay, map[string]NodeResult{"history": ok})
		if err != nil || a.Kind != ActionComplete || string(mustOutput(replay)) != string(before) {
			t.Fatalf("%+v %v", a, err)
		}
	}
}
func mustOutput(v any) []byte { b, _ := json.Marshal(v); return b }

func TestQuorumCannotSkipIdentityOrConflict(t *testing.T) {
	spec, st := startEarlyGraph(t)
	ok := NodeResult{Attempt: 1, Status: "SUCCEEDED", Output: "ok"}
	a, err := Step(spec, st, map[string]NodeResult{"queue": ok, "history": ok})
	if err != nil || a.Kind != ActionWait {
		t.Fatal(a, err)
	}
	a, err = Step(spec, st, map[string]NodeResult{"gpu": {Attempt: 1, Status: "FAILED"}})
	if err != nil || a.Kind != ActionFail {
		t.Fatal(a, err)
	}
	spec, st = startEarlyGraph(t)
	ok.Output = map[string]any{"contradictions": []any{"UID conflict"}}
	a, err = Step(spec, st, map[string]NodeResult{"queue": ok, "gpu": ok})
	if err != nil || a.Kind != ActionFail {
		t.Fatal(a, err)
	}
}

func TestCompileRejectsImpossibleQuorumAndProjection(t *testing.T) {
	for _, tc := range [][2]string{
		{`"n":2`, `"n":4`}, {`"queue","gpu"],"completion"`, `"gpu","gpu"],"completion"`},
		{`"inputs.service.uid"`, `"inputs.service.secret"`}, {`"inputs.service.uid"`, `"nodes.end.output"`},
		{`"inputs.service.uid"`, `"inputs.unknown"`}, {`"inputs.service.uid"`, `"vars.unknown"`},
		{`"deadline_ms":12000`, `"deadline_ms":-1`}, {`"inputs.service.uid"`, `"inputs.service.uid","inputs.service.uid"`},
		{`"role":"archive"`, `"role":"archive","input_refs":["inputs.service"]`},
	} {
		raw := strings.Replace(earlyGraph, tc[0], tc[1], 1)
		if _, _, _, err := Compile([]byte(raw), CompileOptions{}); err == nil {
			t.Fatalf("accepted %s", tc[1])
		}
	}
	raw := `{"entry":"p","nodes":[{"id":"p","type":"parallel","branches":["a","b"],"next":[{"to":"j"}]},{"id":"a","type":"agent","role":"a"},{"id":"b","type":"agent","role":"b"},{"id":"j","type":"join","wait":["p"],"next":[{"to":"end"}]},{"id":"end","type":"end"}]}`
	for _, wait := range []string{`"wait":["p","p"]`, `"wait":["p"],"join_policy":"n_of_m","n":2`} {
		if _, _, _, err := Compile([]byte(strings.Replace(raw, `"wait":["p"]`, wait, 1)), CompileOptions{}); err == nil {
			t.Fatalf("accepted %s", wait)
		}
	}
}
