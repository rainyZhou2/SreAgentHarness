package app

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"go-sre-harness/internal/admission"
	"go-sre-harness/internal/obs"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/store/cpsql/pgdriver"
	"go-sre-harness/internal/store/pg"
	"go-sre-harness/internal/store/pgtx"
	"go-sre-harness/internal/work"
)

type databaseSettings struct {
	idle, lock, statement time.Duration
	retries, maxRunning   int
	admissionTimeout      time.Duration
	admissionLimit        int
}

func databaseConfig(e Env) (databaseSettings, error) {
	cfg := databaseSettings{idle: time.Minute, retries: pg.DefaultTxRetries, admissionTimeout: 45 * time.Second, admissionLimit: 128}
	if raw := e("HARNESS_DB_ADMISSION_TIMEOUT"); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < 0 || d > 5*time.Minute || d > 0 && d < time.Millisecond {
			return databaseSettings{}, errors.New("HARNESS_DB_ADMISSION_TIMEOUT must be 0 or between 1ms and 5m")
		}
		cfg.admissionTimeout = d
	}
	if raw := e("HARNESS_DB_ADMISSION_LIMIT"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > 4096 {
			return databaseSettings{}, errors.New("HARNESS_DB_ADMISSION_LIMIT must be between 1 and 4096")
		}
		cfg.admissionLimit = n
	}
	for _, setting := range []struct {
		name   string
		target *time.Duration
	}{
		{"HARNESS_DB_IDLE_TX_TIMEOUT", &cfg.idle},
		{"HARNESS_DB_LOCK_TIMEOUT", &cfg.lock},
		{"HARNESS_DB_STATEMENT_TIMEOUT", &cfg.statement},
	} {
		raw := e(setting.name)
		if raw == "" {
			continue
		}
		d, err := time.ParseDuration(raw)
		if err != nil || d > time.Duration(math.MaxInt32)*time.Millisecond || d > 0 && d < time.Millisecond || d < 0 && setting.name == "HARNESS_DB_IDLE_TX_TIMEOUT" {
			return databaseSettings{}, fmt.Errorf("%s must be a valid PostgreSQL timeout in milliseconds", setting.name)
		}
		*setting.target = d
	}
	if raw := e("HARNESS_DB_TX_RETRIES"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < -1 || n > pgtx.MaxRetries {
			return databaseSettings{}, fmt.Errorf("HARNESS_DB_TX_RETRIES must be between -1 and %d", pgtx.MaxRetries)
		}
		if n != 0 {
			cfg.retries = n
		}
	}
	if raw := e("HARNESS_MAX_RUNNING_PER_TENANT"); raw != "" {
		n, err := strconv.ParseInt(raw, 10, 32)
		if err != nil || n < 0 {
			return databaseSettings{}, errors.New("HARNESS_MAX_RUNNING_PER_TENANT must be a non-negative 32-bit integer")
		}
		cfg.maxRunning = int(n)
	}
	return cfg, nil
}

func (d databaseSettings) admission(reg *obs.Registry) *admission.Policy {
	if d.admissionTimeout == 0 {
		return nil
	}
	counter := reg.Counter("harness_db_admission_total", "Durable intake retry and capacity events.", "operation", "result")
	return admission.New(d.admissionTimeout, d.admissionLimit, pg.WriterUnavailable, func(operation, result string) {
		counter.Inc(operation, result)
	})
}

func (d databaseSettings) writer(url string) (*pgxpool.Config, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, errors.New("invalid HARNESS_DATABASE_URL")
	}
	pg.ConfigureWriter(cfg)
	if d.idle > 0 {
		cfg.AfterConnect = func(ctx context.Context, c *pgx.Conn) error {
			ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			_, err := c.Exec(ctx, `SELECT set_config('idle_in_transaction_session_timeout', $1, false)`, pgtx.Milliseconds(d.idle))
			return err
		}
	}
	return cfg, nil
}

func (d databaseSettings) control(pool *pgxpool.Pool) *cpsql.Store {
	store := cpsql.OpenPostgres(pgdriver.Wrap(pool))
	store.TxRetries = d.retries
	if d.lock != 0 {
		store.LockTimeout = d.lock
	}
	if d.statement != 0 {
		store.StatementTimeout = d.statement
	}
	return store
}

func teamActivation(kernel *pg.Store, control *cpsql.Store) func(context.Context, work.RunActivation) error {
	return kernel.AuthorizedActivation(func(ctx context.Context, tx pgx.Tx, req work.RunActivation) (time.Time, error) {
		return cpsql.CheckActivationTx(ctx, control, tx.QueryRow, req)
	})
}

func collectPoolMetrics(reg *obs.Registry, pool *pgxpool.Pool) {
	reg.Collect("harness_db_pool_connections", "PostgreSQL connections per process.", func(_ context.Context, emit func(string, map[string]string, float64)) {
		stat := pool.Stat()
		emit("harness_db_pool_connections", map[string]string{"state": "acquired"}, float64(stat.AcquiredConns()))
		emit("harness_db_pool_connections", map[string]string{"state": "idle"}, float64(stat.IdleConns()))
		emit("harness_db_pool_connections", map[string]string{"state": "constructing"}, float64(stat.ConstructingConns()))
		emit("harness_db_pool_limit", nil, float64(stat.MaxConns()))
		emit("harness_db_pool_canceled_acquires", nil, float64(stat.CanceledAcquireCount()))
		emit("harness_db_pool_wait_seconds", nil, stat.EmptyAcquireWaitTime().Seconds())
	})
	reg.Describe("harness_db_pool_limit", "Maximum PostgreSQL connections per process.")
	reg.Describe("harness_db_pool_canceled_acquires", "Pool acquisitions canceled since process start.")
	reg.Describe("harness_db_pool_wait_seconds", "Cumulative time waiting for a free database connection.")
}
