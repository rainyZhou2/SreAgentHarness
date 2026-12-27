package admission

import (
	"context"
	"errors"
	"io"
	"testing"
	"testing/synctest"
	"time"
)

func TestRetryBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		policy := New(45*time.Second, 1, func(err error) bool { return errors.Is(err, io.EOF) }, nil)
		ctx, cancel := policy.Begin(t.Context())
		defer cancel()
		start := time.Now()
		n := 0
		err := Run(ctx, Roles, func(c context.Context) error {
			n++
			if d, ok := c.Deadline(); !ok || time.Until(d) > 10*time.Second {
				t.Fatalf("attempt has no short deadline")
			}
			if time.Since(start) < 21*time.Second {
				return io.EOF
			}
			return nil
		})
		if err != nil || n < 2 || n > 64 {
			t.Fatalf("attempts=%d err=%v", n, err)
		}
		err = Run(ctx, Work, func(context.Context) error { return io.EOF })
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != 45*time.Second {
			t.Fatalf("budget reset after roles: %v %v", time.Since(start), err)
		}
	})
}

func TestAdmissionCancellationAndCapacity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		policy := New(time.Minute, 1, func(err error) bool { return errors.Is(err, io.EOF) }, nil)
		first, cancel := policy.Begin(t.Context())
		other, stop := policy.Begin(t.Context())
		defer stop()
		finished := make(chan error, 1)
		go func() { finished <- Run(first, Work, func(context.Context) error { return io.EOF }) }()
		synctest.Wait()
		n := 0
		op := func(context.Context) error { n++; return nil }
		if err := Run(other, Event, op); !errors.Is(err, ErrUnavailable) || n != 0 {
			t.Fatalf("capacity not enforced: %v, calls=%d", err, n)
		}
		cancel()
		if err := <-finished; !errors.Is(err, context.Canceled) {
			t.Fatalf("cancel during backoff: %v", err)
		}
		if err := Run(other, Event, op); err != nil || n != 1 {
			t.Fatalf("slot not reusable: %v, calls=%d", err, n)
		}
		if err := Run(first, Work, op); !errors.Is(err, context.Canceled) || n != 1 {
			t.Fatalf("cancelled operation executed: %v, calls=%d", err, n)
		}
		if err := Run(t.Context(), Work, func(context.Context) error { n++; return io.EOF }); !errors.Is(err, io.EOF) || n != 2 {
			t.Fatalf("unscoped write retried: %v, calls=%d", err, n)
		}
	})
}

func TestAdmissionRetryAllowlistAndAttemptCap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		policy := New(5*time.Minute, 1, func(error) bool { return true }, nil)
		ctx, cancel := policy.Begin(t.Context())
		defer cancel()
		calls := 0
		attempt := func(context.Context) error { calls++; return io.EOF }
		if err := Run(ctx, Operation("command"), attempt); !errors.Is(err, io.EOF) || calls != 1 {
			t.Errorf("non-idempotent operation replayed %d times: %v", calls, err)
		}
		calls = 0
		if err := Run(ctx, Work, attempt); !errors.Is(err, ErrUnavailable) || !errors.Is(err, io.EOF) || calls != maxAttempts {
			t.Fatalf("attempt cap not enforced: %d %v", calls, err)
		}
	})
}
