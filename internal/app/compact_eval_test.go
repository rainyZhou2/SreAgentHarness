package app

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

func TestCompactEvalWithoutModelSaysSo(t *testing.T) {
	for _, k := range []string{"ANTHROPIC_API_KEY", "GEMINI_API_KEY", "HARNESS_OPENAI_BASE_URL"} {
		t.Setenv(k, "")
	}
	var out, errb bytes.Buffer
	if code := RunCompactEval(context.Background(), []string{"-data", t.TempDir()}, &out, &errb); code != 0 {
		t.Fatalf("exit %d: %s %s", code, out.String(), errb.String())
	}
	s := out.String()
	for _, want := range []string{"deterministic", "NOT run", "n/a", "model input"} {
		if !strings.Contains(s, want) {
			t.Errorf("output missing %q:\n%s", want, s)
		}
	}
	out.Reset()
	if code := RunCompactEval(t.Context(), []string{"-data", t.TempDir(), "-require-exact-evidence"}, &out, &errb); code != 1 || !strings.Contains(out.String(), "NOT run") {
		t.Fatalf("unmeasured evidence must fail closed, got %d: %s", code, errb.String())
	}
}

func TestCompactEvalJSON(t *testing.T) {
	for _, k := range []string{"ANTHROPIC_API_KEY", "GEMINI_API_KEY", "HARNESS_OPENAI_BASE_URL"} {
		t.Setenv(k, "")
	}
	var out bytes.Buffer
	if code := RunCompactEval(context.Background(), []string{"-json", "-data", t.TempDir()}, &out, &bytes.Buffer{}); code != 0 {
		t.Fatalf("exit %d", code)
	}
	if !strings.Contains(out.String(), `"model_configured": false`) {
		t.Fatalf("%s", out.String())
	}
}

func TestCompactEvalStressSeparatesOfflineEvidence(t *testing.T) {
	for _, k := range []string{"ANTHROPIC_API_KEY", "GEMINI_API_KEY", "HARNESS_OPENAI_BASE_URL", "HARNESS_OPENAI_MODEL"} {
		t.Setenv(k, "")
	}
	var out, errors bytes.Buffer
	if code := RunCompactEval(t.Context(), []string{"-json", "-stress", "-data", t.TempDir()}, &out, &errors); code != 0 {
		t.Fatalf("exit %d: %s", code, errors.String())
	}
	for _, field := range []string{"counterexample-start", "counterexample-middle", "counterexample-end", `"round": 1`, `"before_retention"`} {
		if !strings.Contains(out.String(), field) {
			t.Fatalf("missing %s", field)
		}
	}
	if strings.Contains(out.String(), `"raw_summary"`) || strings.Contains(out.String(), `"model_call"`) {
		t.Fatal("unconfigured provider appears to have produced output")
	}
}
