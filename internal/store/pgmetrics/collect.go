package pgmetrics

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go-sre-harness/internal/obs"
	"go-sre-harness/internal/store/cpsql"
)

func Recovery(reg *obs.Registry, runs func(context.Context) (int64, float64, error), control func(context.Context) (cpsql.ControlHealth, error)) {
	reg.Describe("harness_outbox_backlog", "Unpublished Run notifications.")
	reg.Describe("harness_work_outbox_backlog", "Unpublished Work notifications.")
	reg.Describe("harness_dispatch_frozen", "New dispatch is blocked by the regional grant or freeze.")
	reg.Describe("harness_checkpoint_age_seconds", "Age of the last confirmed joint recovery checkpoint.")
	reg.Describe("harness_recovery_scrape_failed", "One or more recovery queries failed.")
	reg.Collect("harness_outbox_oldest_seconds", "Oldest unpublished notification.", func(ctx context.Context, emit func(string, map[string]string, float64)) {
		ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		n, oldest, runErr := runs(ctx)
		if runErr == nil {
			emit("harness_outbox_backlog", nil, float64(n))
			emit("harness_outbox_oldest_seconds", map[string]string{"stream": "run"}, oldest)
		}
		h, workErr := control(ctx)
		if workErr == nil {
			emit("harness_work_outbox_backlog", nil, float64(h.Pending))
			emit("harness_outbox_oldest_seconds", map[string]string{"stream": "work"}, h.Oldest)
			frozen := 0.
			if h.Frozen {
				frozen = 1
			}
			emit("harness_dispatch_frozen", nil, frozen)
			if h.CheckpointAge != nil {
				emit("harness_checkpoint_age_seconds", nil, *h.CheckpointAge)
			}
		}
		failed := 0.
		if runErr != nil || workErr != nil {
			failed = 1
		}
		emit("harness_recovery_scrape_failed", nil, failed)
	})
}

func Pool(reg *obs.Registry, pool *pgxpool.Pool) {
	collectPool(reg, pool, "harness_db_pool_")
}

func CriticalPool(reg *obs.Registry, pool *pgxpool.Pool) {
	collectPool(reg, pool, "harness_db_critical_pool_")
}

func collectPool(reg *obs.Registry, pool *pgxpool.Pool, prefix string) {
	reg.Collect(prefix+"connections", "PostgreSQL connections per process.", func(_ context.Context, emit func(string, map[string]string, float64)) {
		stat := pool.Stat()
		emit(prefix+"connections", map[string]string{"state": "acquired"}, float64(stat.AcquiredConns()))
		emit(prefix+"connections", map[string]string{"state": "idle"}, float64(stat.IdleConns()))
		emit(prefix+"connections", map[string]string{"state": "constructing"}, float64(stat.ConstructingConns()))
		emit(prefix+"limit", nil, float64(stat.MaxConns()))
		emit(prefix+"canceled_acquires", nil, float64(stat.CanceledAcquireCount()))
		emit(prefix+"wait_seconds", nil, stat.EmptyAcquireWaitTime().Seconds())
	})
	reg.Describe(prefix+"limit", "Maximum PostgreSQL connections per process.")
	reg.Describe(prefix+"canceled_acquires", "Pool acquisitions canceled since process start.")
	reg.Describe(prefix+"wait_seconds", "Cumulative time waiting for a free database connection.")
}
