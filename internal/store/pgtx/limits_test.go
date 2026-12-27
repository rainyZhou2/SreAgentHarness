package pgtx

import (
	"context"
	"errors"
	"testing"
)

func TestRetryOnlyAfterKnownRollback(t *testing.T) {
	rolledBack, unknown := errors.New("rolled back"), errors.New("uncertain")
	for _, tc := range []struct {
		name    string
		failure error
		cancel  bool
		want    error
		calls   int
	}{
		{"rolled back", rolledBack, false, nil, 2},
		{"ambiguous", unknown, false, unknown, 1},
		{"cancelled", rolledBack, true, context.Canceled, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			n := 0
			err := Retry(ctx, 3, func(err error) bool { return errors.Is(err, rolledBack) }, func() error {
				n++
				if tc.cancel {
					cancel()
				}
				if n == 1 {
					return tc.failure
				}
				return nil
			})
			if !errors.Is(err, tc.want) || n != tc.calls {
				t.Fatalf("attempts=%d: %v", n, err)
			}
		})
	}
}
