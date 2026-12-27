package app

import (
	"bytes"
	"io"
	"strings"
	"testing"
)

func TestIsLoopback(t *testing.T) {
	for addr, want := range map[string]bool{
		"127.0.0.1:8080": true, "localhost:1": true, "[::1]:9": true,
		"0.0.0.0:8080": false, ":8080": false, "10.0.0.5:80": false, "nonsense": false,
	} {
		if got := isLoopback(addr); got != want {
			t.Errorf("isLoopback(%q)=%v want %v", addr, got, want)
		}
	}
}

func TestLocalModelAvailability(t *testing.T) {
	env := map[string]string{}
	getenv := func(key string) string { return env[key] }
	banner := func() string { return localBanner("localhost:8080", t.TempDir(), getenv) }
	if !strings.Contains(banner(), "not configured") {
		t.Fatal("unconfigured model should be visible")
	}
	env["HARNESS_OPENAI_BASE_URL"] = "http://localhost/v1"
	if !strings.Contains(banner(), "invalid configuration") {
		t.Fatal("incomplete route accepted")
	}
	env["HARNESS_OPENAI_MODEL"] = "selected"
	env["GEMINI_API_KEY"] = "private-value"
	got := banner()
	if !strings.Contains(got, "gemini") || !strings.Contains(got, "openai") || strings.Contains(got, "private-value") {
		t.Fatal("provider list is incomplete or includes credentials")
	}
}

func TestLocalInitRejectsEmptyModelBeforeProbing(t *testing.T) {
	var stderr bytes.Buffer
	code := localInit(t.Context(), t.TempDir(), "openai", func(string) string { return "" },
		strings.NewReader("http://127.0.0.1:1/v1\n\n\n"), io.Discard, &stderr)
	if code != 2 || !strings.Contains(stderr.String(), "model name") {
		t.Fatalf("code %d, error %s", code, stderr.String())
	}
}
