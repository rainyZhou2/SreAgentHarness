package cpsql

import (
	"context"
	"database/sql"

	"go-sre-harness/internal/experience"
)

type queryReader interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func (s *Store) reader() queryReader {
	if s.snapshot != nil {
		return s.snapshot
	}
	return s.db
}

func (s *Store) IncidentReport(ctx context.Context, q experience.Query) (experience.Report, error) {
	opts := &sql.TxOptions{ReadOnly: true}
	if s.d == Postgres {
		opts.Isolation = sql.LevelRepeatableRead
	}
	tx, err := s.db.BeginTx(ctx, opts)
	if err != nil {
		return experience.Report{}, err
	}
	defer tx.Rollback()
	snapshot := *s
	snapshot.snapshot = tx
	report, err := (experience.Source{Ledger: &snapshot}).Report(ctx, q)
	if err != nil {
		return experience.Report{}, err
	}
	if err := tx.Commit(); err != nil {
		return experience.Report{}, err
	}
	return report, nil
}
