package artifact

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestCopySnapshot(t *testing.T) {
	from, _ := newS3(t)
	to, dst := newS3(t)
	ctx := t.Context()
	ref, _, err := from.Put(ctx, "org", "trace", []byte("confirmed"))
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"", strings.Replace(ref, "org", "other", 1), ref + "z", strings.Replace(ref, "trace", "..", 1), ref} {
		if n, err := CopySnapshot(ctx, from, to, "org", []string{ref, bad}); err == nil || n != 0 || dst.puts != 0 {
			t.Fatalf("preflight %q: copied %d, %v", bad, n, err)
		}
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := CopySnapshot(cancelled, from, to, "org", []string{ref}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation: %v", err)
	}
	other := "s3://org/trace/" + strings.Repeat("a", 64)
	if n, err := CopySnapshot(ctx, from, to, "org", []string{ref, other}); !errors.Is(err, ErrNotFound) || n != 1 {
		t.Fatalf("partial: %d %v", n, err)
	}
	if n, err := CopySnapshot(ctx, from, to, "org", []string{ref}); err != nil || n != 1 || dst.puts != 1 {
		t.Fatalf("restart %d %v puts=%d", n, err, dst.puts)
	}
	dst.mu.Lock()
	for k := range dst.objects {
		dst.objects[k] = []byte("tampered")
	}
	dst.mu.Unlock()
	verify := false
	to.cfg.VerifyWrites = &verify
	if n, err := CopySnapshot(ctx, from, to, "org", []string{ref}); !errors.Is(err, ErrCorrupt) || n != 0 {
		t.Fatalf("unverified restore %d %v", n, err)
	}
}
