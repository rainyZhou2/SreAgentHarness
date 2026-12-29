package inspection

import (
	"encoding/json"
	"strings"
	"testing"

	"go-sre-harness/internal/artifact"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/workbench/forkinput"
)

func TestBatchDigestsBoundToArgumentsVersionAndPart(t *testing.T) {
	ctx := t.Context()
	arts := artifact.NewMemory()
	r := Reader{Artifacts: arts}
	const argumentsJSON = `{"calls":[{"name":"health","tool_version":"1","args":{"service":"a","limit":9007199254740993}},{"name":"health","tool_version":"1","args":{"limit":9007199254740992,"service":"a"}}]}`
	input, err := json.Marshal(domain.ToolCall{Name: domain.BatchToolName, Args: json.RawMessage(argumentsJSON)})
	if err != nil {
		t.Fatal(err)
	}
	in, ih, err := arts.Put(ctx, "t", "tool-input", input)
	if err != nil {
		t.Fatal(err)
	}
	const observations = `{"observations":[{"step_seq":2,"part":1,"tool":"health","tool_version":"1","args":{"limit":9007199254740993,"service":"a"},"outcome":"ok"},{"step_seq":2,"part":2,"tool":"health","tool_version":"1","outcome":"error"}]}`
	for _, tc := range []struct{ name, raw, want string }{
		{"valid", observations, ""},
		{"swapped", strings.Replace(observations, `"part":2`, `"part":1`, 1), "observation_unavailable"},
		{"wrong_arguments", strings.Replace(observations, "0993", "0992", 1), "arguments_mismatch"},
		{"missing_version", strings.Replace(observations, `"tool_version":"1",`, "", 1), "tool_version_missing"},
		{"version_drift", strings.Replace(observations, `"tool_version":"1"`, `"tool_version":"2"`, 1), "tool_version_mismatch"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, oh, err := arts.Put(ctx, "t", "observation", []byte(tc.raw))
			if err != nil {
				t.Fatal(err)
			}
			st := domain.Step{TenantID: "t", Seq: 2, Kind: domain.StepTool, Status: domain.StepSucceeded, InputRef: in, InputHash: ih, OutputRef: &out, OutputHash: &oh}
			var item step
			calls, gap := r.tools(ctx, st, map[string]arguments{}, &item)
			if gap != tc.want {
				t.Fatalf("gap %q want %q", gap, tc.want)
			}
			if gap != "" {
				return
			}
			recording := forkinput.Recording{SchemaVersion: 3, ThroughStep: 2, ThroughStatus: "SUCCEEDED", Calls: calls}
			if recording.Validate() != nil || len(calls) != 2 || calls[1].Outcome != "error" || calls[0].ArgsHash == calls[1].ArgsHash || len(item.Calls[1].Changes) != 1 || item.Calls[1].Changes[0].Path != "/limit" {
				t.Fatalf("lost batch identity %+v", item)
			}
		})
	}
}

func TestArgumentDifferencesRedactDynamicKeysAndLimitDepth(t *testing.T) {
	before := arguments{leaves: map[string]string{}}
	after := arguments{leaves: map[string]string{}}
	if !flatten(map[string]any{"private-key": "private-value", "filters": []any{1, 2}}, "", 0, before.leaves) || !flatten(map[string]any{"filters": []any{1, 3}, "service": "private-service"}, "", 0, after.leaves) {
		t.Fatal("failed to flatten")
	}
	d := changes(before, after)
	b, err := json.Marshal(d)
	if err != nil || strings.Contains(string(b), "private") || len(d) != 3 || d[0].Kind != "changed" || d[1].Kind != "added" || d[2].Kind != "removed" {
		t.Fatalf("incorrect or unsafe diff %v", string(b))
	}
	if flatten(make([]any, 257), "", 0, map[string]string{}) || flatten("n", "", 17, map[string]string{}) {
		t.Fatal("unbounded diff")
	}
}
