package workengine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/work"
)

type ReviewObserver func(context.Context, work.Work, action.Record) (ReviewEvidence, error)

type ReviewQueue struct {
	Tenant      string
	Reviewer    ModelReviewer
	Observe     ReviewObserver
	Concurrency int
	Interval    time.Duration
}

func (e *Engine) RunReviews(ctx context.Context, q ReviewQueue) error {
	if e.store == nil || e.Actions == nil || e.Actions.DryRun || e.Service == nil ||
		strings.TrimSpace(q.Tenant) == "" || q.Observe == nil || q.Reviewer.Gateway == nil ||
		q.Reviewer.Alias == "" || strings.TrimSpace(q.Reviewer.Actor) == "" ||
		len(q.Reviewer.Grants) == 0 || len(q.Reviewer.Grants) > 256 ||
		q.Concurrency < 1 || q.Concurrency > 64 || q.Interval < 100*time.Millisecond {
		return ErrReviewScope
	}
	scan := func(ctx context.Context, after string, n int) ([]action.Record, error) {
		return e.store.PendingReviews(ctx, q.Tenant, after, n)
	}
	visit := func(ctx context.Context, a action.Record) error {
		_, err := e.review(ctx, q.Reviewer, q.Tenant, a.ID, q.Observe)
		return err
	}
	return runReviewQueue(ctx, q.Concurrency, q.Interval, scan, visit, e.log.With("tenant", q.Tenant))
}

func runReviewQueue(ctx context.Context, concurrency int, interval time.Duration, scan func(context.Context, string, int) ([]action.Record, error), visit func(context.Context, action.Record) error, log *slog.Logger) error {
	var wg sync.WaitGroup
	defer wg.Wait()
	t := time.NewTicker(interval)
	defer t.Stop()
	slots := make(chan struct{}, concurrency)
	after := ""
	for ctx.Err() == nil {
		if n := cap(slots) - len(slots); n > 0 {
			scanCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			records, err := scan(scanCtx, after, n)
			cancel()
			if err != nil {
				if ctx.Err() == nil {
					log.Warn("review scan failed", "error_type", fmt.Sprintf("%T", err))
				}
			} else {
				for _, a := range records {
					after = a.ID
					slots <- struct{}{}
					wg.Add(1)
					go func() {
						defer wg.Done()
						defer func() { <-slots }()
						attempt, cancel := context.WithTimeout(ctx, time.Minute)
						defer cancel()
						if err := visit(attempt, a); err != nil && ctx.Err() == nil && !errors.Is(err, action.ErrVersionConflict) {
							log.Warn("review unavailable", "action_id", a.ID, "error_type", fmt.Sprintf("%T", err))
						}
					}()
				}
				if len(records) < n {
					after = ""
				}
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
		}
	}
	return ctx.Err()
}
