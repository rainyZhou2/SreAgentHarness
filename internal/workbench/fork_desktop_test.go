package workbench

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"go-sre-harness/internal/cpkit"
)

func TestForkDesktopCommittedPrefix(t *testing.T) {
	h := func(value string) string { return cpkit.HashBytes([]byte(value)) }
	call := fmt.Sprintf(`{"step_seq":2,"part":1,"status":"SUCCEEDED","tool_hash":%q,"version_hash":%q,"args_hash":%q,"output_hash":%q,"outcome":"ok","window":"unknown"}`, h("tools"), h("v1"), h("args"), h("output"))
	base := fmt.Sprintf(`{"schema_version":3,"through_step":3,"through_status":"SUCCEEDED","calls":[%s,%s]}`, call, strings.Replace(call, `"part":1`, `"part":2`, 1))
	other := strings.Replace(base, h("args"), h("other"), 1)
	fork := func(raw string, n int64) (ForkReport, error) {
		return ForkRecording([]byte(raw), h(raw), n, []byte(other), h(other))
	}
	report, err := fork(base, 3)
	if err != nil || len(report.Calls) != 2 || !report.Calls[0].ArgsChanged || report.Calls[1].Changed || report.Calls[1].Part != 2 {
		t.Fatalf("desktop comparison: %+v %v", report, err)
	}
	var page bytes.Buffer
	if err := report.HTML(&page); err != nil || !strings.Contains(page.String(), "时间窗") {
		t.Fatalf("missing time window notice: %s %v", page.String(), err)
	}
	if _, err := fork(base, 2); err == nil {
		t.Fatal("accepted cutoff other than the exported step")
	}
	for _, pair := range [][2]string{
		{`"through_status":"SUCCEEDED"`, `"through_status":"RUNNING"`},
		{`"part":2`, `"part":1`}, {`"part":1,`, ""}, {`"step_seq":2`, `"step_seq":4`},
		{`"status":"SUCCEEDED"`, `"status":"RUNNING"`},
		{`"status":"SUCCEEDED"`, `"status":"FAILED"`},
		{`"part":2`, `"part":1,"part":2`},
		{`"part":2`, `"PART":1,"part":2`},
		{`"part":2`, `"part":2,"target":"private-field"`},
		{h("v1"), "v1"}, {h("tools"), ""}, {h("output"), ""},
		{`"unknown"`, `"private-field"`}, {`"ok"`, `"private-field"`},
	} {
		if _, err := fork(strings.Replace(base, pair[0], pair[1], 1), 3); err == nil || strings.Contains(err.Error(), "private-field") {
			t.Errorf("bad input accepted or leaked: %v %v", pair, err)
		}
	}
	if _, err := fork(strings.Replace(base, h("v1"), "", 1), 3); err == nil || !strings.Contains(err.Error(), "version") {
		t.Fatal("missing version was not explained", err)
	}
}

func TestForkDesktopExplicitZeroStep(t *testing.T) {
	h := cpkit.HashBytes([]byte("hash"))
	raw := fmt.Sprintf(`{"schema_version":3,"through_step":0,"through_status":"SUCCEEDED","calls":[{"step_seq":0,"status":"SUCCEEDED","tool_hash":%q,"version_hash":%q,"args_hash":%q,"output_hash":%q,"outcome":"ok"}]}`, h, h, h, h)
	fork := func(r string) error {
		_, err := ForkRecording([]byte(r), cpkit.HashBytes([]byte(r)), 0, nil, "")
		return err
	}
	if err := fork(raw); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{`"through_step":0,`, `"step_seq":0,`} {
		if err := fork(strings.Replace(raw, key, "", 1)); err == nil {
			t.Fatal("implicit zero accepted", key)
		}
	}
}

func TestForkLegacyWindowAndUnambiguousInput(t *testing.T) {
	const source = `{"schema_version":2,"calls":[{"step_seq":1,"tool":"query","version":"v1","args":{"window":{"start":"2026-01-01T00:00:00Z","end":"2026-01-01T01:00:00Z"}},"outcome":"ok","output":{"text":"secret"}}]}`
	fork := func(raw string) (ForkReport, error) {
		return ForkRecording([]byte(raw), cpkit.HashBytes([]byte(raw)), 1, nil, "")
	}
	for _, test := range []struct{ raw, want string }{
		{source, "included"},
		{strings.Replace(source, "01:00:00", "00:00:00", 1), "missing"},
		{strings.Replace(source, "start", "other", 1), "missing"},
	} {
		got, err := fork(test.raw)
		if err != nil || got.Calls[0].Window != test.want {
			t.Errorf("expected %s: %+v %v", test.want, got, err)
		}
	}
	for _, pair := range [][2]string{
		{`"step_seq":1`, `"step_seq":0,"step_seq":1`},
		{`"schema_version":2`, `"schema_version":3,"schema_version":2`},
		{`"outcome":"ok"`, `"outcome":"ok","OUTCOME":"ok"`},
		{`"text":"secret"`, `"text":"secret","text":"substituted"`},
	} {
		if _, err := fork(strings.Replace(source, pair[0], pair[1], 1)); err == nil {
			t.Errorf("ambiguous input accepted: %v", pair)
		}
	}
}

func TestForkModelProjectionLimits(t *testing.T) {
	call := CallDiff{Tool: "private-name", Version: "private-version", Step: 8675309, Part: 1, Outcome: "ok", Window: "missing", Presence: "both"}
	model := ForkModel{Model: "local"}
	run := func(row CallDiff, n int, target ForkModel) (string, error) {
		r := ForkReport{ThroughStatus: "SUCCEEDED"}
		for range n {
			r.Calls = append(r.Calls, row)
		}
		req, err := r.forkRequest(target)
		if err != nil {
			return "", err
		}
		return req.Messages[0].Parts[0].Text, nil
	}
	body, err := run(call, 1, model)
	if err != nil || strings.Contains(body, "private-") || strings.Contains(body, "8675309") || !strings.Contains(body, "SUCCEEDED") || !strings.Contains(body, "missing") {
		t.Errorf("privacy or cutoff gap: %q %v", body, err)
	}
	for _, n := range []int{0, 33} {
		if _, err := run(call, n, model); err == nil {
			t.Errorf("accepted %d calls", n)
		}
	}
	for _, field := range []string{"outcome", "other_outcome", "presence", "window", "other_window", "model_digest", "model"} {
		unsafe := call
		target := model
		const secret = "private leak"
		switch field {
		case "outcome":
			unsafe.Outcome = secret
		case "other_outcome":
			unsafe.OtherOutcome = secret
		case "window":
			unsafe.Window = secret
		case "other_window":
			unsafe.OtherWindow = secret
		case "presence":
			unsafe.Presence = secret
		case "model_digest":
			target.Digest = secret
		case "model":
			target.Model = secret
		}
		if _, err := run(unsafe, 1, target); err == nil || strings.Contains(err.Error(), secret) {
			t.Errorf("untrusted %s", field)
		}
	}
}
