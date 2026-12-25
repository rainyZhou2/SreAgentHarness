package notify

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
)

func TestLocalDropsAndBoundedRedelivery(t *testing.T) {
	l := NewLocal(1)
	l.redeliverSem = make(chan struct{}, 1)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Fill buffer of size 1, then overflow once.
	_ = l.Publish(ctx, "", "", []byte(`{"run_id":"r1"}`))
	_ = l.Publish(ctx, "", "", []byte(`{"run_id":"r2"}`))
	if got := l.Drops(); got != 1 {
		t.Fatalf("drops=%d want 1", got)
	}

	// Schedule two redeliveries when pool capacity is 1: second must be dropped.
	l.scheduleRedeliver(ctx, "", []byte(`{"run_id":"r1"}`), time.Hour)
	l.scheduleRedeliver(ctx, "", []byte(`{"run_id":"r2"}`), time.Hour)
	if got := l.RedeliveryDrops(); got != 1 {
		t.Fatalf("redeliveryDrops=%d want 1", got)
	}
}

func TestLocalRedeliveryBoundCancellationAndRouting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := NewLocal(1)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		b.scheduleRedeliver(ctx, "", nil, time.Hour)
		if len(b.redeliverSem) != 0 {
			t.Error("cancelled handler scheduled redelivery")
		}
		synctest.Wait()
		b.scheduleRedeliver(t.Context(), WorkSubject, []byte("work"), 0)
		select {
		case payload := <-b.workCh:
			if string(payload) != "work" {
				t.Fatalf("unexpected payload %q", payload)
			}
		case <-time.After(time.Second):
			t.Fatal("missing redelivery")
		}
		synctest.Wait()
		if len(b.ch) != 0 || len(b.redeliverSem) != 0 {
			t.Fatal("incorrect work redelivery or leaked slot")
		}
	})
}

func TestLocalPublishOwnsQueuedBytes(t *testing.T) {
	b := NewLocal(1)
	data := []byte("before")
	if err := b.Publish(t.Context(), "", "", data); err != nil {
		t.Fatal(err)
	}
	data[0] = 'X'
	if got := string(<-b.ch); got != "before" {
		t.Errorf("caller mutated queued payload: %s", got)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := b.Publish(ctx, "", "", data); err != context.Canceled || len(b.ch) != 0 {
		t.Fatal("cancelled publish accepted")
	}
}
