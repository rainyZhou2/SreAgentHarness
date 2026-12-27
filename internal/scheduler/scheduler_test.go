package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"go-sre-harness/internal/domain"
)

type unavailableStore struct {
	OutboxStore
	calls int
}

func (s *unavailableStore) ClaimOutbox(context.Context, int, time.Duration) ([]domain.OutboxMessage, error) {
	s.calls++
	return nil, errors.New("no writer")
}
func TestPublisherBacksOffAndCancels(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		s := &unavailableStore{}
		p := Publisher{Store: s, Interval: 100 * time.Millisecond, Log: slog.New(slog.DiscardHandler)}
		if err := p.Run(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		if s.calls < 4 || s.calls > 13 {
			t.Errorf("attempts during outage: %d", s.calls)
		}
	})
}
