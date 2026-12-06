// Package migrations embeds and applies the versioned SQL schema.
package migrations

import (
	"context"
	"embed"
	"fmt"
	"io/fs"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed *.sql
var files embed.FS

// Apply runs every not-yet-applied migration in lexical order, each in its own
// transaction, under an advisory lock so concurrent processes do not race.
func Apply(ctx context.Context, pool *pgxpool.Pool) error {
	return ApplyUntil(ctx, pool, "")
}

// Versions lists the embedded migration versions in order.
func Versions() []string {
	names, _ := fs.Glob(files, "*.sql")
	sort.Strings(names)
	out := make([]string, len(names))
	for i, n := range names {
		out[i] = strings.TrimSuffix(n, ".sql")
	}
	return out
}

// Source returns the SQL of one migration version.
func Source(version string) ([]byte, error) { return files.ReadFile(version + ".sql") }

// ApplyUntil applies migrations up to and including version last (empty:
// all). Upgrade tests use it to build an older schema, seed it, then
// apply the rest.
func ApplyUntil(ctx context.Context, pool *pgxpool.Pool, last string) error {
	names, err := fs.Glob(files, "*.sql")
	if err != nil {
		return err
	}
	sort.Strings(names)
	if last != "" {
		known := false
		for i, n := range names {
			if strings.TrimSuffix(n, ".sql") == last {
				names, known = names[:i+1], true
				break
			}
		}
		if !known {
			return fmt.Errorf("unknown migration %q", last)
		}
	}

	conn, err := pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()

	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock(7242001)`); err != nil {
		return err
	}
	defer conn.Exec(context.WithoutCancel(ctx), `SELECT pg_advisory_unlock(7242001)`) //nolint:errcheck

	var ledgerKind string
	if err := conn.QueryRow(ctx, `SELECT coalesce((
		SELECT relkind::text FROM pg_catalog.pg_class
		WHERE oid = pg_catalog.to_regclass('schema_migrations')
	), '')`).Scan(&ledgerKind); err != nil {
		return err
	}
	if ledgerKind != "" && ledgerKind != "r" && ledgerKind != "p" {
		return fmt.Errorf("migration ledger is not a table: run migrations with the canonical database connection")
	}
	if _, err := conn.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
		version TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now())`); err != nil {
		return err
	}
	for _, name := range names {
		version := strings.TrimSuffix(name, ".sql")
		var exists bool
		if err := conn.QueryRow(ctx,
			`SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = $1)`, version).Scan(&exists); err != nil {
			return err
		}
		if exists {
			continue
		}
		body, err := files.ReadFile(name)
		if err != nil {
			return err
		}
		err = pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, string(body)); err != nil {
				return fmt.Errorf("migration %s: %w", name, err)
			}
			_, err := tx.Exec(ctx, `INSERT INTO schema_migrations (version) VALUES ($1)`, version)
			return err
		})
		if err != nil {
			return err
		}
	}
	return nil
}
