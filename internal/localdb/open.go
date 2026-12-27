package localdb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"time"

	"modernc.org/sqlite"

	"go-sre-harness/internal/diskspace"
)

type Limits struct {
	MaxBytes     int64
	MinFreeBytes int64
}

var ErrCapacity = diskspace.ErrCapacity

func URI(path string) string {
	if path == ":memory:" {
		return "file::memory:"
	}
	name := filepath.ToSlash(path)
	if filepath.VolumeName(path) != "" {
		name = "/" + name
	}
	return "file:" + (&url.URL{Path: name}).EscapedPath()
}

func Open(path string, limits Limits) (*sql.DB, error) {
	if path == "" || limits.MaxBytes < 0 || limits.MinFreeBytes < 0 {
		return nil, errors.New("invalid SQLite path or storage limits")
	}
	c := &connector{dsn: URI(path) + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)&_pragma=synchronous(FULL)", dir: filepath.Dir(path), limits: limits}
	if path == ":memory:" {
		c.limits.MinFreeBytes = 0
	}
	db := sql.OpenDB(c)
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

type connector struct {
	driver   sqlite.Driver
	dsn, dir string
	limits   Limits
}

func (c *connector) Driver() driver.Driver { return &c.driver }

type sqliteConn interface {
	driver.Conn
	driver.ConnBeginTx
	driver.ConnPrepareContext
	driver.ExecerContext
	driver.QueryerContext
	driver.Pinger
	driver.SessionResetter
	driver.Validator
}

// SQLite limits are connection-scoped. database/sql may replace the writer after cancellation.
func (c *connector) Connect(ctx context.Context) (driver.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := c.check(); err != nil {
		return nil, err
	}
	raw, err := c.driver.Open(c.dsn)
	if err != nil {
		return nil, err
	}
	conn, ok := raw.(sqliteConn)
	if !ok {
		raw.Close()
		return nil, errors.New("SQLite driver lacks required connection interfaces")
	}
	if c.limits.MaxBytes > 0 {
		if err := limitPages(ctx, conn, c.limits.MaxBytes); err != nil {
			conn.Close()
			return nil, err
		}
	}
	if c.limits.MinFreeBytes == 0 {
		return raw, nil
	}
	return &guardedConn{sqliteConn: conn, check: c.check}, nil
}
func (c *connector) check() error { return diskspace.Check(c.dir, c.limits.MinFreeBytes, 0) }

func pragma(ctx context.Context, c sqliteConn, query string) (int64, error) {
	rows, err := c.QueryContext(ctx, query, nil)
	if err != nil {
		return 0, err
	}
	var value [1]driver.Value
	if err := errors.Join(rows.Next(value[:]), rows.Close()); err != nil {
		return 0, err
	}
	n, ok := value[0].(int64)
	if !ok || n <= 0 {
		return 0, errors.New("invalid SQLite page limit")
	}
	return n, nil
}
func limitPages(ctx context.Context, c sqliteConn, bytes int64) error {
	size, err := pragma(ctx, c, "PRAGMA page_size")
	if err != nil {
		return err
	}
	pages := bytes / size
	if pages < 1 {
		return ErrCapacity
	}
	actual, err := pragma(ctx, c, fmt.Sprintf("PRAGMA max_page_count=%d", pages))
	if err != nil {
		return err
	}
	if actual > pages {
		return fmt.Errorf("%w: existing database exceeds database_max_bytes", ErrCapacity)
	}
	_, err = c.ExecContext(ctx, fmt.Sprintf("PRAGMA journal_size_limit=%d; PRAGMA wal_autocheckpoint=%d", min(bytes/4, 64<<20), min(max(pages/4, 1), 1000)), nil)
	return err
}

type guardedConn struct {
	sqliteConn
	check func() error
}

func (c *guardedConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if !opts.ReadOnly {
		if err := c.check(); err != nil {
			return nil, err
		}
	}
	return c.sqliteConn.BeginTx(ctx, opts)
}
func (c *guardedConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if err := c.check(); err != nil {
		return nil, err
	}
	return c.sqliteConn.ExecContext(ctx, query, args)
}
