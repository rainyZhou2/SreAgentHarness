package artifact

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
)

func TestLocalCapacity(t *testing.T) {
	root := t.TempDir()
	fs := &FS{Root: root, MaxBytes: 6}
	ref, _, err := fs.Put(t.Context(), "t", "evidence", []byte("one"))
	if err != nil {
		t.Fatal(err)
	}
	fs = &FS{Root: root, MaxBytes: 6}
	var successes atomic.Int32
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			_, _, err := fs.Put(t.Context(), "t", "evidence", []byte{'a', 'b', byte(i)})
			if err == nil {
				successes.Add(1)
			} else if !errors.Is(err, ErrCapacity) {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if successes.Load() != 1 {
		t.Fatal(successes.Load())
	}
	if r, _, err := fs.Put(t.Context(), "t", "evidence", []byte("one")); err != nil || r != ref {
		t.Fatal(r, err)
	}
	if err := fs.Delete(t.Context(), "t", ref); err != nil {
		t.Fatal(err)
	}
	if _, _, err := fs.Put(t.Context(), "t", "evidence", []byte("two")); err != nil {
		t.Fatal(err)
	}
}
