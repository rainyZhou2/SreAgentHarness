package workengine

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"go-sre-harness/internal/action"
)

func TestReviewQueueProgressAndDrain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	first := make(chan struct{})
	drained := make(chan struct{})
	done := make(chan error, 1)
	scan := func(ctx context.Context, after string, n int) ([]action.Record, error) {
		if n < 1 || n > 2 {
			t.Errorf("invalid capacity %d", n)
		}
		switch after {
		case "":
			return []action.Record{{Plan: action.Plan{ID: "slow"}}, {Plan: action.Plan{ID: "bad"}}}, nil
		case "bad":
			return []action.Record{{Plan: action.Plan{ID: "next"}}}, nil
		default:
			return nil, nil
		}
	}
	visit := func(ctx context.Context, a action.Record) error {
		switch a.ID {
		case "slow":
			close(first)
			<-ctx.Done()
			close(drained)
		case "bad":
			return errors.New("unavailable")
		case "next":
			select {
			case <-first:
				cancel()
			case <-ctx.Done():
			}
		}
		return nil
	}
	go func() { done <- runReviewQueue(ctx, 2, time.Millisecond, scan, visit, slog.Default()) }()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	select {
	case <-drained:
	default:
		t.Fatal("returned before active review drained")
	}
}
func TestReviewQueueDisabledWithoutDelegation(t *testing.T) {
	e := new(Engine)
	if err := e.RunReviews(t.Context(), ReviewQueue{Tenant: "test", Concurrency: 1}); !errors.Is(err, ErrReviewScope) {
		t.Fatalf("got %v", err)
	}
}
