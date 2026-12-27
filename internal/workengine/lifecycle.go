package workengine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"go-sre-harness/internal/orchestration"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/work"
)

type LifecycleQueue struct {
	Tenant, Actor string
	Grants        []orchestration.LifecycleGrant
	Adapter       orchestration.LifecycleAdapter
	Concurrency   int
	Interval      time.Duration
}

func (e *Engine) lifecycle(q LifecycleQueue) (*orchestration.Lifecycle, error) {
	if e.store == nil || e.Service == nil || e.Actions == nil || e.Actions != e.Service.Actions || q.Concurrency < 1 || q.Concurrency > 64 || q.Interval < time.Second || q.Interval > time.Minute {
		return nil, orchestration.ErrLifecycleScope
	}
	return orchestration.NewLifecycle(e.Service, q.Tenant, q.Actor, q.Grants, q.Adapter)
}

func (e *Engine) ValidateLifecycle(q LifecycleQueue) error {
	_, err := e.lifecycle(q)
	return err
}

func (e *Engine) RunLifecycle(ctx context.Context, q LifecycleQueue) error {
	l, err := e.lifecycle(q)
	if err != nil {
		return err
	}
	var templates []string
	var horizon time.Duration
	for _, g := range q.Grants {
		templates = append(templates, g.IncidentTemplate, g.CorrectionTemplate)
		horizon = max(horizon, g.DueAfter.D())
	}
	slices.Sort(templates)
	templates = slices.Compact(templates)
	scan := func(ctx context.Context, after cpsql.LifecycleCursor, n int) ([]cpsql.LifecycleCursor, error) {
		return e.store.PendingLifecycle(ctx, q.Tenant, templates, e.Service.Clock.Now().Add(-horizon), after, n)
	}
	return runLifecycleQueue(ctx, q.Concurrency, q.Interval, scan, l.Advance, e.log.With("tenant", q.Tenant))
}

func runLifecycleQueue(ctx context.Context, concurrency int, interval time.Duration, scan func(context.Context, cpsql.LifecycleCursor, int) ([]cpsql.LifecycleCursor, error), visit func(context.Context, string) error, log *slog.Logger) error {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var wg sync.WaitGroup
	defer wg.Wait()
	slots := make(chan struct{}, concurrency)
	var after cpsql.LifecycleCursor
	for ctx.Err() == nil {
		if n := cap(slots) - len(slots); n > 0 {
			scanCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			rows, err := scan(scanCtx, after, n)
			cancel()
			if err != nil && ctx.Err() == nil {
				log.Warn("lifecycle scan failed", "error_type", fmt.Sprintf("%T", err))
			} else if ctx.Err() == nil {
				for _, row := range rows {
					after = row
					slots <- struct{}{}
					wg.Go(func() {
						defer func() { <-slots }()
						if err := visit(ctx, row.WorkID); err != nil && ctx.Err() == nil && !errors.Is(err, work.ErrVersionConflict) {
							log.Warn("lifecycle step failed", "work_id", row.WorkID, "error_type", fmt.Sprintf("%T", err))
						}
					})
				}
				if len(rows) < n {
					after = cpsql.LifecycleCursor{}
				}
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
	return ctx.Err()
}
