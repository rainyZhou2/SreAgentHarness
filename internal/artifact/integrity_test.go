package artifact

import (
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestFSIntegrity(t *testing.T) {
	fs := &FS{Root: t.TempDir()}
	data := []byte("good")
	ref, _, err := fs.Put(t.Context(), "t", "result", data)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(fs.Root, strings.TrimPrefix(ref, "fs://"))
	if err = os.WriteFile(path, []byte("evil"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = fs.Get(t.Context(), "t", ref); !errors.Is(err, ErrCorrupt) {
		t.Fatal("accepted corrupt artifact", err)
	}
	if _, _, err = fs.Put(t.Context(), "t", "result", data); !errors.Is(err, ErrCorrupt) {
		t.Fatal("accepted corrupt duplicate", err)
	}
}
func TestFSRejectsLinkedTenant(t *testing.T) {
	fs := &FS{Root: t.TempDir()}
	external := t.TempDir()
	if err := os.Symlink(external, filepath.Join(fs.Root, "t")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := fs.Put(t.Context(), "t", "result", []byte("test")); err == nil {
		t.Fatal("wrote outside root")
	}
}

func TestReplayExpiryReleasesQuotaAndPreservesRecentReuse(t *testing.T) {
	fs := &FS{Root: t.TempDir(), MaxBytes: 6}
	ctx := t.Context()
	for _, v := range []string{"one", "two"} {
		ref, _, err := fs.Put(ctx, "t", "model-request", []byte(v))
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(fs.Root, strings.TrimPrefix(ref, "fs://"))
		at := time.Now().Add(-48 * time.Hour)
		if err = os.Chtimes(path, at, at); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := fs.Put(ctx, "t", "model-request", []byte("one")); err != nil {
		t.Fatal(err)
	}
	report, err := fs.PruneReplay(ctx, time.Now().Add(-time.Hour), false, 1)
	if err != nil || report.Files != 1 || report.Bytes != 3 {
		t.Fatal(report, err)
	}
	if _, _, err = fs.Put(ctx, "t", "result", []byte("new")); err != nil {
		t.Fatal(err)
	}
	fs.MinFreeBytes = math.MaxInt64
	fs.MaxBytes = 0
	if _, _, err = fs.Put(ctx, "t", "result", []byte("blocked")); err == nil {
		t.Fatal("ignored disk reserve")
	}
}

func TestNoCrossTenantLinks(t *testing.T) {
	fs := &FS{Root: t.TempDir()}
	ctx := t.Context()
	ref, _, err := fs.Put(ctx, "victim", "result", []byte("answer"))
	if err != nil {
		t.Fatal(err)
	}
	if err = os.Symlink("victim", filepath.Join(fs.Root, "reader")); err != nil {
		t.Fatal(err)
	}
	alias := strings.Replace(ref, "victim", "reader", 1)
	if _, err = fs.Get(ctx, "reader", alias); err == nil {
		t.Fatal("read another tenant")
	}
	if err = fs.Delete(ctx, "reader", alias); err == nil {
		t.Fatal("deleted another tenant")
	}
	if _, err = fs.Get(ctx, "victim", ref); err != nil {
		t.Fatal(err)
	}
}
