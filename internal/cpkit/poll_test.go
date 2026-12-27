package cpkit

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

func TestPollBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var b PollBackoff
		wait := func(want time.Duration) {
			t.Helper()
			now := time.Now()
			if err := b.Wait(t.Context(), time.Millisecond); err != nil {
				t.Fatal(err)
			}
			if got := time.Since(now); got < want || got > want+min(want/2, time.Second) {
				t.Fatalf("delay %s for base %s", got, want)
			}
		}
		for _, ms := range []int{250, 500, 1000, 2000, 4000, 4000} {
			wait(time.Duration(ms) * time.Millisecond)
		}
		b.Reset()
		wait(250 * time.Millisecond)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := b.Wait(ctx, time.Second); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	})
}
