package workengine

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"go-sre-harness/internal/orchestration"
	"go-sre-harness/internal/store/cpsql"
)

func TestLifecycleQueueDisabledAndDrains(t *testing.T) {
	if err := new(Engine).RunLifecycle(t.Context(), LifecycleQueue{}); !errors.Is(err, orchestration.ErrLifecycleScope) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var active atomic.Int32
	var peak atomic.Int32
	first := make(chan struct{})
	scan := func(ctx context.Context, after cpsql.LifecycleCursor, n int) ([]cpsql.LifecycleCursor, error) {
		if n < 1 || n > 2 {
			t.Errorf("capacity: %d", n)
		}
		switch after.WorkID {
		case "":
			return []cpsql.LifecycleCursor{{WorkID: "slow"}, {WorkID: "busy"}}, nil
		case "busy":
			return []cpsql.LifecycleCursor{{WorkID: "next"}}, nil
		}
		return nil, nil
	}
	visit := func(ctx context.Context, id string) error {
		count := active.Add(1)
		defer active.Add(-1)
		if count == 2 {
			peak.Store(count)
		}
		if count > 2 {
			t.Error("unbounded work")
		}
		switch id {
		case "slow":
			close(first)
			<-ctx.Done()
		case "busy":
			select {
			case <-first:
			case <-ctx.Done():
			}
			return errors.New("unavailable")
		case "next":
			cancel()
		}
		return nil
	}
	err := runLifecycleQueue(ctx, 2, time.Millisecond, scan, visit, slog.Default())
	if !errors.Is(err, context.Canceled) || peak.Load() != 2 || active.Load() != 0 {
		t.Fatal(err, peak.Load(), active.Load())
	}
}
