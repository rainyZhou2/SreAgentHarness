package app

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestReleaseGateRejectsSameInput(t *testing.T) {
	path := filepath.Join(t.TempDir(), "proof.json")
	if err := os.WriteFile(path, []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	code := Govern(t.Context(), "release-gate", []string{"-baseline", path, "-candidate", path}, func(string) string { return "" }, io.Discard, &stderr)
	if code != 2 || !strings.Contains(stderr.String(), "separate files") {
		t.Fatalf("code %d: %s", code, stderr.String())
	}
}
