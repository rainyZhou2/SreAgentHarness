package workbench

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/eval"
)

func TestRecordingForkIsBoundRedactedAndOffline(t *testing.T) {
	call := eval.RecordedCall{StepSeq: 2, Tool: "observe", Version: "v1", Target: "private-target", Args: json.RawMessage(`{"token":"private-input"}`), Outcome: "ok", Output: json.RawMessage(`{"value":"private-result"}`)}
	rec := eval.Recording{SchemaVersion: 2, Goal: "private-goal", Calls: []eval.RecordedCall{call}}
	write := func(r eval.Recording) []byte {
		raw, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	base := write(rec)
	rec.Calls[0].Args = json.RawMessage(`{"token":"new"}`)
	other := write(rec)
	run := func() ForkReport {
		out, err := ForkRecording(base, cpkit.HashBytes(base), 2, other, cpkit.HashBytes(other))
		if err != nil || len(out.Calls) != 1 || !out.Calls[0].Changed || !out.Calls[0].ArgsChanged || out.Calls[0].OutputChanged {
			t.Fatal(out, err)
		}
		return out
	}
	a, b := run(), run()
	if a.Run == b.Run || a.Run == "" {
		t.Fatal("shared fork identity")
	}
	var html bytes.Buffer
	if err := a.HTML(&html); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(html.String(), "private-") || strings.Contains(string(writeJSONFork(t, a)), "private-") {
		t.Fatal("private field exposed")
	}
	for _, step := range []int64{0, 1, 3} {
		if _, err := ForkRecording(base, cpkit.HashBytes(base), step, nil, ""); err == nil {
			t.Fatal("uncommitted fork", step)
		}
	}
	if _, err := ForkRecording(base, cpkit.HashBytes(other), 2, nil, ""); err == nil {
		t.Fatal("digest mismatch")
	}
	rec.Calls[0].Version = ""
	missing := write(rec)
	if _, err := ForkRecording(missing, cpkit.HashBytes(missing), 2, nil, ""); err == nil {
		t.Fatal("missing version")
	}
}

func writeJSONFork(t *testing.T, v ForkReport) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
