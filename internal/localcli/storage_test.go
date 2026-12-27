package localcli

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"

	"go-sre-harness/internal/localstore"
)

func TestStorageCommands(t *testing.T) {
	dir := t.TempDir()
	db, err := localstore.Open(filepath.Join(dir, "harness.db"))
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	base, delta := filepath.Join(root, "base"), filepath.Join(root, "delta")
	for _, tc := range []struct {
		cmd  string
		args []string
		want int
		text string
	}{
		{"backup", []string{"-out", base}, 0, "backup written"},
		{"backup", []string{"-base", base, "-out", delta}, 0, "block deltas"},
		{"restore", []string{"-base", base, "-data", filepath.Join(root, "other"), delta}, 0, "restored"},
		{"archive", nil, 0, "would archive"},
		{"archive", []string{"-older-than", "30d", "-yes"}, 0, "archived"},
		{"archive", []string{"-older-than", "999999999d"}, 2, "invalid"},
		{"archive", []string{"-limit", "0"}, 2, "limit"},
	} {
		var log bytes.Buffer
		code := Storage(t.Context(), tc.cmd, tc.args, dir, &log, &log)
		if code != tc.want || !strings.Contains(log.String(), tc.text) {
			t.Fatalf("%s %d %s", tc.cmd, code, log.String())
		}
	}
}
