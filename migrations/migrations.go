// Package migrations embeds and applies the versioned PostgreSQL schema.
package migrations

import (
	"context"
	"crypto/sha256"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed *.sql
var files embed.FS

const baseline = "0053_baseline"

var ErrLegacyLedger = errors.New("pre-baseline migration ledger: stop all replicas and verify a backup before harness migrate --adopt-baseline")

type migration struct {
	version, checksum, sql string
}

func newMigration(version string, body []byte) migration {
	return migration{version: version, checksum: fmt.Sprintf("%x", sha256.Sum256(body)), sql: string(body)}
}

var embeddedPlan = sync.OnceValues(func() ([]migration, error) {
	versions := Versions()
	validName := regexp.MustCompile(`^[0-9]{4}_[a-z][a-z0-9_]*$`)
	plan := make([]migration, len(versions))
	for i, version := range versions {
		if !validName.MatchString(version) || (i > 0 && version[:4] <= plan[i-1].version[:4]) {
			return nil, fmt.Errorf("invalid or duplicate migration number in %q", version)
		}
		body, err := Source(version)
		if err != nil {
			return nil, err
		}
		plan[i] = newMigration(version, body)
	}
	if len(plan) == 0 || plan[0].version != baseline {
		return nil, errors.New("invalid embedded migration baseline")
	}
	return plan, nil
})

func Versions() []string {
	names, err := fs.Glob(files, "*.sql")
	if err != nil {
		return nil
	}
	for i, name := range names {
		names[i] = strings.TrimSuffix(name, ".sql")
	}
	return names
}

func Source(version string) ([]byte, error) { return files.ReadFile(version + ".sql") }

const createLedger = `CREATE TABLE schema_migrations (
 version text PRIMARY KEY,
 applied_at timestamptz NOT NULL DEFAULT now(),
 checksum text NOT NULL
)`

func ledger(ctx context.Context, tx pgx.Tx) (bool, error) {
	var canonical, checksummed bool
	err := tx.QueryRow(ctx, `SELECT c.relkind='r' AND c.relnamespace=current_schema()::regnamespace AND c.relpersistence='p'
 AND NOT c.relrowsecurity AND NOT c.relhassubclass AND NOT c.relispartition
 AND NOT EXISTS (SELECT FROM pg_catalog.pg_trigger WHERE tgrelid=c.oid AND NOT tgisinternal)
 AND NOT EXISTS (SELECT FROM pg_catalog.pg_rewrite WHERE ev_class=c.oid),
 EXISTS (SELECT 1 FROM pg_catalog.pg_attribute WHERE attrelid=c.oid AND attname='checksum' AND NOT attisdropped)
 FROM pg_catalog.pg_class c WHERE c.oid=pg_catalog.to_regclass('schema_migrations')`).Scan(&canonical, &checksummed)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("inspect migration ledger: %w", err)
	case !canonical:
		return false, errors.New("migration ledger must be a permanent table in the current schema")
	case !checksummed:
		return true, ErrLegacyLedger
	}
	return true, nil
}

func appliedPrefix(ctx context.Context, tx pgx.Tx, plan []migration) (int, error) {
	rows, err := tx.Query(ctx, `SELECT version, checksum FROM schema_migrations ORDER BY version COLLATE "C" LIMIT $1`, len(plan)+1)
	if err != nil {
		return 0, fmt.Errorf("read migration ledger: %w", err)
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		var version, checksum string
		if err := rows.Scan(&version, &checksum); err != nil {
			return 0, err
		}
		if n >= len(plan) {
			return 0, errors.New("migration ledger is newer than this build")
		}
		if version != plan[n].version {
			return 0, fmt.Errorf("inconsistent migration ledger: expected %s at position %d", plan[n].version, n+1)
		}
		if checksum != plan[n].checksum {
			return 0, fmt.Errorf("migration ledger checksum mismatch for %s", version)
		}
		n++
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if n == 0 {
		return 0, errors.New("empty migration ledger")
	}
	return n, nil
}

func Current(ctx context.Context, pool *pgxpool.Pool) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var version string
	err := pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		exists, err := ledger(ctx, tx)
		if err != nil {
			return err
		}
		if !exists {
			return errors.New("missing migration ledger")
		}
		plan, err := embeddedPlan()
		if err != nil {
			return err
		}
		n, err := appliedPrefix(ctx, tx, plan)
		if err != nil {
			return err
		}
		version = plan[n-1].version
		return nil
	})
	if err != nil {
		return "", err
	}
	return version, nil
}

func (m migration) record(ctx context.Context, tx pgx.Tx) error {
	tag, err := tx.Exec(ctx, `INSERT INTO schema_migrations (version, checksum) VALUES ($1,$2)`, m.version, m.checksum)
	if err != nil {
		return fmt.Errorf("record migration %s: %w", m.version, err)
	}
	if tag.RowsAffected() != 1 {
		return errors.New("migration ledger rejected record")
	}
	return nil
}

func Apply(ctx context.Context, pool *pgxpool.Pool) error { return run(ctx, pool, false) }

// AdoptBaseline permits an offline conversion of a verified pre-baseline database.
func AdoptBaseline(ctx context.Context, pool *pgxpool.Pool) error { return run(ctx, pool, true) }

func run(ctx context.Context, pool *pgxpool.Pool, adopt bool) error {
	plan, err := embeddedPlan()
	if err != nil {
		return err
	}
	return migrate(ctx, pool, plan, adopt)
}

func migrate(ctx context.Context, pool *pgxpool.Pool, plan []migration, adopt bool) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	for done := false; !done; {
		err := pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(7242001)`); err != nil {
				return err
			}
			exists, err := ledger(ctx, tx)
			if adopt && errors.Is(err, ErrLegacyLedger) {
				done = len(plan) == 1
				return convert(ctx, tx, plan[0])
			}
			if err != nil {
				return err
			}
			n, err := prepare(ctx, tx, plan, exists, adopt)
			if err != nil {
				return err
			}
			if n == len(plan) {
				done = true
				return nil
			}
			next := plan[n]
			if _, err := tx.Exec(ctx, next.sql); err != nil {
				return fmt.Errorf("migration %s: %w", next.version, err)
			}
			done = n+1 == len(plan)
			return next.record(ctx, tx)
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func prepare(ctx context.Context, tx pgx.Tx, plan []migration, exists, adopt bool) (int, error) {
	if exists {
		return appliedPrefix(ctx, tx, plan)
	}
	if adopt {
		return 0, errors.New("cannot adopt a missing migration ledger")
	}
	_, err := tx.Exec(ctx, createLedger)
	return 0, err
}
