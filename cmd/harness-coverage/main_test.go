package main

import (
	"bytes"
	"encoding/json"
	"testing"
)

func TestCoverageCommandBindsInputsWithoutAnswers(t *testing.T) {
	const dir = "../../bench/public"
	test := func(args ...string) map[string]any {
		t.Helper()
		var output bytes.Buffer
		if err := run(t.Context(), append([]string{"-suite", dir}, args...), &output); err != nil {
			t.Fatal(err)
		}
		var data map[string]any
		if err := json.Unmarshal(output.Bytes(), &data); err != nil {
			t.Fatal(err)
		}
		return data
	}
	b := test("-mode", "inputs", "-adapter", dir+"/adapter.json", "-source", dir+"/controller.py")
	if len(b["tasks"].([]any)) != 6 || b["adapter_digest"] == nil || b["labels"] != nil || b["reference"] != nil {
		t.Fatal(b)
	}
	if r := test(); r["common_tasks"] != float64(8) || r["candidate"] != nil {
		t.Fatal(r)
	}
	for _, args := range [][]string{{"-suite", dir, "-adapter", dir + "/adapter.json"}, {"-suite", dir, "-results", "unknown"}, {"-mode", "unknown"}} {
		var dst bytes.Buffer
		if err := run(t.Context(), args, &dst); err == nil || dst.Len() != 0 {
			t.Fatalf("invalid invocation accepted: %v", args)
		}
	}
}
