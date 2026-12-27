package pgdriver

import (
	"database/sql"
	"errors"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
)

func Wrap(pool *pgxpool.Pool) (*sql.DB, func(error) string) {
	return stdlib.OpenDBFromPool(pool), constraint
}
func constraint(err error) string {
	var p *pgconn.PgError
	if errors.As(err, &p) {
		return p.ConstraintName
	}
	return ""
}
