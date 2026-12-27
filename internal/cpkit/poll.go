package cpkit

import (
	"context"
	"math/rand/v2"
	"time"
)

type PollBackoff struct {
	delay time.Duration
}

func (b *PollBackoff) Reset() { b.delay = 0 }

func (b *PollBackoff) Wait(ctx context.Context, interval time.Duration) error {
	if b.delay == 0 {
		b.delay = max(interval, 250*time.Millisecond)
	} else if b.delay < 4*time.Second {
		b.delay = min(2*b.delay, 4*time.Second)
	}
	jitter := rand.N(min(b.delay/2, time.Second))
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(b.delay + jitter):
		return nil
	}
}
