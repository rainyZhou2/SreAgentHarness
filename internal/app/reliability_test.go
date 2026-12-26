package app

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"go-sre-harness/internal/workbench"
)

func TestReliabilityCLI(t *testing.T) {
	input := "../workbench/testdata/reliability.json"
	var stdout, stderr bytes.Buffer
	run := func(args ...string) int {
		return WorkBench(t.Context(), append([]string{"reliability"}, args...), func(string) string { t.Fatal("offline comparison accessed environment"); return "" }, &stdout, &stderr)
	}
	output := filepath.Join(t.TempDir(), "result.json")
	if code := run(input, "-out", output); code != 1 {
		t.Fatal(code, stderr.String())
	}
	b, err := os.ReadFile(output)
	var report workbench.ReliabilityComparison
	if err != nil || json.Unmarshal(b, &report) != nil || report.Decision != "hold" || !report.Simulated || report.Overall.Pairs != 8 || report.Overall.Candidate.Review != nil {
		t.Fatal(err, string(b))
	}
	if code := run(input); code != 1 || !bytes.Equal(b, stdout.Bytes()) {
		t.Fatalf("nondeterministic result %d", code)
	}
	if code := run(); code != 2 {
		t.Fatal(code)
	}
	for _, invalid := range []string{`{"future":true}`, `{} {}`} {
		if err := os.WriteFile(output, []byte(invalid), 0600); err != nil {
			t.Fatal(err)
		}
		if code := run(output); code != 2 {
			t.Fatal(code)
		}
	}
}
