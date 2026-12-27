package pg

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net"
	"syscall"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestWriterUnavailable(t *testing.T) {
	for _, err := range []error{
		io.EOF, io.ErrUnexpectedEOF, driver.ErrBadConn, net.ErrClosed,
		pgconn.ErrReadOnlyConnection, pgconn.ErrStandbyConnection, pgconn.ErrConnClosed,
		&net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED},
		&net.DNSError{IsTemporary: true}, syscall.ECONNRESET, context.DeadlineExceeded,
		&pgconn.PgError{Code: "53300"}, &pgconn.PgError{Code: "25006"}, &pgconn.PgError{Code: "08006"}, &pgconn.PgError{Code: "08007"},
		&pgconn.PgError{Code: "57P01"}, &pgconn.PgError{Code: "57P02"}, &pgconn.PgError{Code: "57P03"},
	} {
		if !WriterUnavailable(fmt.Errorf("writer: %w", err)) {
			t.Errorf("unrecognized writer outage %v", err)
		}
	}
	for _, err := range []error{
		nil, context.Canceled, errors.New("read only connection"), errors.New("EOF"),
		&pgconn.PgError{Code: "23505"}, &pgconn.PgError{Code: "42501"}, &pgconn.PgError{Code: "28P01"},
		&pgconn.PgError{Code: "40001"}, &pgconn.PgError{Code: "40P01"}, &pgconn.PgError{Code: "57014"},
	} {
		if WriterUnavailable(err) {
			t.Errorf("unsafe or redundant failure retry %v", err)
		}
	}
}
