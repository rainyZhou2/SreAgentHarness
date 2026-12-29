package orchestration

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"go-sre-harness/internal/evidence"
)

func TestObserverClockSkew(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		s := new(Service)
		observed := time.Now().Add(63 * time.Millisecond)
		if err := s.awaitObservation(ctx, observed); err != nil || time.Now().Before(observed) {
			t.Fatalf("accepted before local time caught up: %v", err)
		}
		now := time.Now()
		if err := s.awaitObservation(ctx, now.Add(time.Second)); !errors.Is(err, evidence.ErrInvalid) || !time.Now().Equal(now) {
			t.Fatalf("far future: %v", err)
		}
		canceled, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
		defer cancel()
		if err := s.awaitObservation(canceled, now.Add(90*time.Millisecond)); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("deadline: %v", err)
		}
		s.Clock = func() time.Time { return now }
		if err := s.awaitObservation(ctx, now.Add(50*time.Millisecond)); !errors.Is(err, evidence.ErrInvalid) {
			t.Fatalf("clock did not advance: %v", err)
		}
	})
}
