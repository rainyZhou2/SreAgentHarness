package obs

import "testing"

func TestTraceSampleRatio(t *testing.T) {
	env := func(m map[string]string) func(string) string {
		return func(k string) string { return m[k] }
	}
	if got := traceSampleRatio(env(map[string]string{"OTEL_TRACES_SAMPLER_ARG": "NaN", "HARNESS_TRACE_SAMPLE_RATIO": "0.4"})); got != 0.4 {
		t.Fatalf("NaN should fall back, got %v", got)
	}
	if got := traceSampleRatio(env(nil)); got != 1.0 {
		t.Fatalf("default=%v want 1.0", got)
	}
	if got := traceSampleRatio(env(map[string]string{"OTEL_TRACES_SAMPLER_ARG": "0.25"})); got != 0.25 {
		t.Fatalf("otel=%v want 0.25", got)
	}
	if got := traceSampleRatio(env(map[string]string{"HARNESS_TRACE_SAMPLE_RATIO": "0.1"})); got != 0.1 {
		t.Fatalf("harness=%v want 0.1", got)
	}
	if got := traceSampleRatio(env(map[string]string{"OTEL_TRACES_SAMPLER_ARG": "0.5", "HARNESS_TRACE_SAMPLE_RATIO": "0.1"})); got != 0.5 {
		t.Fatalf("otel precedence=%v want 0.5", got)
	}
	if got := traceSampleRatio(env(map[string]string{"OTEL_TRACES_SAMPLER_ARG": "1.5"})); got != 1.0 {
		t.Fatalf("out of range=%v want 1.0", got)
	}
	if got := traceSampleRatio(env(map[string]string{"HARNESS_TRACE_SAMPLE_RATIO": "bad"})); got != 1.0 {
		t.Fatalf("invalid=%v want 1.0", got)
	}
}
