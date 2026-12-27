package main

import (
	"bytes"
	"io/fs"
	"regexp"
	"testing"
)

func TestDesktopAssets(t *testing.T) {
	assets, err := fs.Sub(frontendAssets, "frontend/bundle")
	if err != nil {
		t.Fatal(err)
	}
	if info, err := fs.Stat(assets, "renderer-licenses.txt"); err != nil || info.Size() == 0 {
		t.Fatalf("missing renderer notices: %v", err)
	}
	index, err := fs.ReadFile(assets, "index.html")
	if err != nil || !bytes.Contains(index, []byte(`id="root"`)) {
		t.Fatalf("missing React entry point: %v", err)
	}
	refs := regexp.MustCompile(`(?:src|href)="\./(assets/[^"]+)"`).FindAllSubmatch(index, -1)
	if len(refs) == 0 {
		t.Fatal("missing compiled assets")
	}
	for _, ref := range refs {
		if info, err := fs.Stat(assets, string(ref[1])); err != nil || info.Size() == 0 {
			t.Errorf("missing embedded asset %s: %v", ref[1], err)
		}
	}
}
