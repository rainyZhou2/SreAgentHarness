//go:build nextui

package main

import (
	"bytes"
	"io/fs"
	"testing"
)

func TestDesktopAssets(t *testing.T) {
	for _, tc := range []struct {
		ui, marker string
	}{
		{"", `id="root"`},
		{"next", `id="root"`},
		{"legacy", `id="btn-customize"`},
	} {
		assets, err := desktopAssets(tc.ui)
		if err != nil {
			t.Fatal(err)
		}
		index, err := fs.ReadFile(assets, "index.html")
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Contains(index, []byte(tc.marker)) {
			t.Errorf("unexpected workspace entry point for DESKTOP_UI=%q", tc.ui)
		}
	}
}
