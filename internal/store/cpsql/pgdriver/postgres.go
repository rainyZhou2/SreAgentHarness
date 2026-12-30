package pgdriver

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"

	"go-sre-harness/internal/admission"
)

func Wrap(pool *pgxpool.Pool) (*sql.DB, func(error) string) {
	return stdlib.OpenDBFromPool(pool), constraint
}

type schedulerConnector struct {
	driver.Connector
	critical driver.Connector
}

func (c schedulerConnector) Connect(ctx context.Context) (driver.Conn, error) {
	if admission.IsCriticalWork(ctx) {
		return c.critical.Connect(ctx)
	}
	return c.Connector.Connect(ctx)
}

func WrapScheduler(pool, critical *pgxpool.Pool) (*sql.DB, func(error) string) {
	if critical == nil {
		return Wrap(pool)
	}
	db := sql.OpenDB(schedulerConnector{stdlib.GetPoolConnector(pool), stdlib.GetPoolConnector(critical)})
	// Each checkout must reselect a pool and reapply the tenant session.
	// Only pgx may retain idle connections or queue acquisition requests.
	db.SetMaxIdleConns(0)
	return db, constraint
}

func constraint(err error) string {
	var p *pgconn.PgError
	if errors.As(err, &p) {
		return p.ConstraintName
	}
	return ""
}
