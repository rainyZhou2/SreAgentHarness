// Package cpsql persists the agent control plane (works, event inbox,
// watches, world state, actions, outcomes, evidence) on PostgreSQL (team
// mode) and SQLite (local mode) with one implementation over database/sql.
//
// The dialects differ only where they must: placeholders, row locks
// (FOR UPDATE / SKIP LOCKED on PostgreSQL; SQLite serializes writers through
// one connection), and timestamp encoding (TIMESTAMPTZ vs. integer
// microseconds, so ordering comparisons are exact in both). The same
// contract tests run against both stores.
//
// Every state change runs in one transaction that also appends the Work
// timeline event, so state and history never diverge. All queries are
// tenant-scoped; PostgreSQL additionally enforces row-level security.
package cpsql

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/governance"
	"go-sre-harness/internal/incident/duty"
	"go-sre-harness/internal/localdb"
	"go-sre-harness/internal/store/pgtx"
)

// Dialect selects SQL differences.
type Dialect int

const (
	Postgres Dialect = iota
	SQLite
)

// Store implements the control-plane store ports.
type Store struct {
	constraintName   func(error) string
	Kernel           action.EffectLedger
	IncidentPolicies duty.Policies
	snapshot         *sql.Tx
	db               *sql.DB
	d                Dialect
	Clock            cpkit.Clock
	// TxRetries re-runs transactions PostgreSQL rolled back (deadlock,
	// serialization failure, lock timeout).
	TxRetries                     int
	LockTimeout, StatementTimeout time.Duration
	// Fairness orders Works at claim time (aging, tenant fairness).
	Fairness                   Fairness
	RequireActionAuthorization bool
	ActionSecurityTier         governance.Tier
	ownsDB                     bool
}

func OpenPostgres(db *sql.DB, constraintName func(error) string) *Store {
	return &Store{db: db, d: Postgres, TxRetries: 3, LockTimeout: 5 * time.Second, StatementTimeout: 15 * time.Second, ownsDB: true, constraintName: constraintName}
}

//go:embed schema.sql
var sqliteSchema string

type sqliteMigration struct{ version, body string }

func sqliteMigrations() ([]sqliteMigration, error) {
	var result []sqliteMigration
	const marker = "-- migration "
	source, ok := strings.CutPrefix(sqliteSchema, marker)
	if !ok {
		return nil, errors.New("missing SQLite migration header")
	}
	for {
		block, rest, more := strings.Cut(source, "\n"+marker)
		version, body, ok := strings.Cut(block, "\n")
		if !ok || version == "" || strings.TrimSpace(body) == "" || len(result) > 0 && version <= result[len(result)-1].version {
			return nil, fmt.Errorf("invalid SQLite migration %q", version)
		}
		result = append(result, sqliteMigration{version, body})
		if !more {
			return result, nil
		}
		source = rest
	}
}

func checkedPrefix(rows *sql.Rows, migrations []sqliteMigration) (int, error) {
	defer rows.Close()
	applied := 0
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return 0, err
		}
		if applied >= len(migrations) || migrations[applied].version != v {
			return 0, fmt.Errorf("unknown or out-of-order control plane migration %q", v)
		}
		applied++
	}
	return applied, rows.Err()
}

// ValidateSQLiteSnapshot checks a restored copy without creating tables or running migrations.
func ValidateSQLiteSnapshot(ctx context.Context, path string) error {
	db, err := sql.Open("sqlite", localdb.URI(path)+"?mode=ro")
	if err != nil {
		return err
	}
	defer db.Close()
	var result string
	if err := db.QueryRowContext(ctx, "PRAGMA quick_check").Scan(&result); err != nil {
		return err
	}
	if result != "ok" {
		return errors.New("SQLite consistency check failed")
	}
	migrations, err := sqliteMigrations()
	if err != nil {
		return err
	}
	rows, err := db.QueryContext(ctx, "SELECT version FROM cp_schema_migrations ORDER BY version")
	if err != nil {
		return err
	}
	n, err := checkedPrefix(rows, migrations)
	if err != nil {
		return err
	}
	if n == 0 {
		return errors.New("missing control plane migration history")
	}
	var exists bool
	return db.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM agent_works)").Scan(&exists)
}

// OpenSQLite opens (creating if needed) a SQLite control-plane database and
// applies its schema migrations.
func OpenSQLite(path string) (*Store, error) {
	return OpenSQLiteWithLimits(path, localdb.Limits{})
}
func OpenSQLiteWithLimits(path string, limits localdb.Limits) (*Store, error) {
	db, err := localdb.Open(path, limits)
	if err != nil {
		return nil, err
	}
	s := &Store{db: db, d: SQLite, ownsDB: true}
	if err := s.migrateSQLite(context.Background()); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

// Close releases the database handle.
func (s *Store) Close() error {
	if s.ownsDB {
		return s.db.Close()
	}
	return nil
}

// DB exposes the handle (tests, health checks).
func (s *Store) DB() *sql.DB { return s.db }

// Dialect reports the dialect.
func (s *Store) Dialect() Dialect { return s.d }

func OpenSharedSQLite(ctx context.Context, db *sql.DB) (*Store, error) {
	if db == nil || db.Stats().MaxOpenConnections != 1 {
		return nil, errors.New("shared SQLite requires a single connection")
	}
	s := &Store{db: db, d: SQLite}
	if err := s.migrateSQLite(ctx); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *Store) migrateSQLite(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := applySQLiteSchema(ctx, tx); err != nil {
		return err
	}
	return tx.Commit()
}

func applySQLiteSchema(ctx context.Context, tx *sql.Tx) error {
	migrations, err := sqliteMigrations()
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS cp_schema_migrations (version TEXT PRIMARY KEY, applied_at INTEGER NOT NULL)`); err != nil {
		return err
	}
	rows, err := tx.QueryContext(ctx, "SELECT version FROM cp_schema_migrations ORDER BY version")
	if err != nil {
		return err
	}
	applied, err := checkedPrefix(rows, migrations)
	if err != nil {
		return err
	}
	for _, m := range migrations[applied:] {
		if _, err := tx.ExecContext(ctx, m.body); err != nil {
			return fmt.Errorf("sqlite migration %s: %w", m.version, err)
		}
		if _, err := tx.ExecContext(ctx, "INSERT INTO cp_schema_migrations(version,applied_at) VALUES(?,?)", m.version, time.Now().UnixMicro()); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) now() time.Time { return s.Clock.Now() }

// q rewrites ? placeholders into $n for PostgreSQL. Queries never contain a
// literal question mark.
func (s *Store) q(query string) string {
	if s.d != Postgres {
		return query
	}
	var b strings.Builder
	n := 0
	for i := 0; i < len(query); i++ {
		if query[i] == '?' {
			n++
			b.WriteByte('$')
			b.WriteString(strconv.Itoa(n))
			continue
		}
		b.WriteByte(query[i])
	}
	return b.String()
}

// forUpdate is the row-lock suffix (PostgreSQL only).
func (s *Store) forUpdate() string {
	if s.d == Postgres {
		return " FOR UPDATE"
	}
	return ""
}

// skipLocked is the queue-claim suffix (PostgreSQL only).
func (s *Store) skipLocked() string {
	if s.d == Postgres {
		return " FOR UPDATE SKIP LOCKED"
	}
	return ""
}

// t encodes a timestamp for the dialect.
func (s *Store) t(v time.Time) any {
	if s.d == SQLite {
		return v.UTC().UnixMicro()
	}
	return v.UTC()
}

// tp encodes an optional timestamp.
func (s *Store) tp(v *time.Time) any {
	if v == nil || v.IsZero() {
		return nil
	}
	return s.t(*v)
}

// js encodes a JSON value as text (accepted by JSONB and TEXT columns).
func js(v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case json.RawMessage:
		if len(x) == 0 {
			return nil
		}
		return string(x)
	}
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	if string(b) == "null" {
		return nil
	}
	return string(b)
}

// ts scans a timestamp from either dialect.
type ts struct {
	T     time.Time
	Valid bool
}

func (x *ts) Scan(v any) error {
	switch t := v.(type) {
	case nil:
		x.Valid = false
	case time.Time:
		x.T, x.Valid = t.UTC(), true
	case int64:
		x.T, x.Valid = time.UnixMicro(t).UTC(), true
	case []byte:
		return x.parse(string(t))
	case string:
		return x.parse(t)
	default:
		return fmt.Errorf("cpsql: cannot scan %T into a timestamp", v)
	}
	return nil
}

func (x *ts) parse(s string) error {
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		x.T, x.Valid = time.UnixMicro(n).UTC(), true
		return nil
	}
	for _, layout := range []string{time.RFC3339Nano, "2006-01-02 15:04:05.999999999-07:00", "2006-01-02 15:04:05.999999-07"} {
		if t, err := time.Parse(layout, s); err == nil {
			x.T, x.Valid = t.UTC(), true
			return nil
		}
	}
	return fmt.Errorf("cpsql: bad timestamp %q", s)
}

func (x ts) ptr() *time.Time {
	if !x.Valid {
		return nil
	}
	t := x.T
	return &t
}

// jb scans a JSON column (JSONB or TEXT) into raw bytes.
type jb []byte

func (x *jb) Scan(v any) error {
	switch t := v.(type) {
	case nil:
		*x = nil
	case []byte:
		*x = append((*x)[:0], t...)
	case string:
		*x = []byte(t)
	default:
		b, err := json.Marshal(t)
		if err != nil {
			return err
		}
		*x = b
	}
	return nil
}

// ns scans a nullable string.
type ns struct{ sql.NullString }

func (x ns) S() string { return x.String }

func nullStr(v string) any {
	if v == "" {
		return nil
	}
	return v
}

// tx runs fn in a transaction, retrying PostgreSQL transactions the server
// guarantees were rolled back. fn must be re-runnable.
func (s *Store) tx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	return pgtx.Retry(ctx, s.TxRetries, retryable, func() error { return s.tx1(ctx, fn) })
}

func (s *Store) applyTxLimits(ctx context.Context, tx *sql.Tx) error {
	lock, stmt := pgtx.Milliseconds(s.LockTimeout), pgtx.Milliseconds(s.StatementTimeout)
	if lock == "" && stmt == "" {
		return nil
	}
	_, err := tx.ExecContext(ctx, pgtx.SetTimeouts, lock, stmt)
	return err
}

func (s *Store) tx1(ctx context.Context, fn func(tx *sql.Tx) error) (err error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		if p := recover(); p != nil {
			tx.Rollback()
			panic(p)
		}
		if err != nil {
			tx.Rollback()
		}
	}()
	if s.d == Postgres {
		if err = s.applyTxLimits(ctx, tx); err != nil {
			return err
		}
	}
	if err = fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func retryable(err error) bool {
	var pe interface{ SQLState() string }
	if errors.As(err, &pe) {
		switch pe.SQLState() {
		case "40001", "40P01", "55P03":
			return true
		}
	}
	return false
}

// isUnique reports a unique-constraint violation in either dialect.
func isUnique(err error, constraint string) bool {
	if err == nil {
		return false
	}
	var pe interface{ SQLState() string }
	if errors.As(err, &pe) {
		return pe.SQLState() == "23505" && (constraint == "" || strings.Contains(err.Error(), constraint))
	}
	msg := err.Error()
	return strings.Contains(msg, "UNIQUE constraint failed") && (constraint == "" || strings.Contains(msg, constraint))
}

type rowScanner interface {
	Scan(dest ...any) error
}

func placeholders(n int) string {
	if n <= 0 {
		return ""
	}
	return strings.TrimSuffix(strings.Repeat("?,", n), ",")
}

func anys[T any](v []T) []any {
	out := make([]any, len(v))
	for i := range v {
		out[i] = v[i]
	}
	return out
}
