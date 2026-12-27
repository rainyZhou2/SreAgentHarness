package localstore

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"go-sre-harness/internal/domain"
)

func TestRunOrderAndDispatchRespectVisibilityAndRetryDelay(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "index.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if s != nil {
			_ = s.Close()
		}
	}()
	var visible string
	for i, user := range []string{"one", "one", "two"} {
		r, _, err := s.CreateRun(ctx, domain.CreateRunRequest{TenantID: "t", GoalRef: "g", InitiatorType: "user", InitiatorID: user})
		if err != nil {
			t.Fatal(err)
		}
		if i == 1 {
			visible = r.ID
		}
		if i == 2 {
			l, err := s.ClaimStep(ctx, r.ID, "worker", time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.CommitFailure(ctx, l, domain.StepFailure{Class: domain.FailRetryable, RetryAfter: time.Hour}); err != nil {
				t.Fatal(err)
			}
		}
	}
	for i := 0; i < 2; i++ {
		if i == 1 {
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			s, err = Open(path)
			if err != nil {
				t.Fatal(err)
			}
		}
		if ids := s.RunnableRuns(); len(ids) != 2 {
			t.Fatalf("dispatched delayed work %v", ids)
		}
		got, err := s.ListRunsFor(ctx, "t", "", 1, "one")
		if err != nil || len(got) != 1 || got[0].ID != visible {
			t.Fatalf("wrong visible page %v %v", got, err)
		}
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := s.ListRuns(cancelled, "t", "", 10); !errors.Is(err, context.Canceled) {
			t.Fatalf("ignored cancellation: %v", err)
		}
	}
}
