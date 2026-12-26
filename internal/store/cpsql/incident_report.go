package cpsql

import (
	"context"
	"database/sql"

	"go-sre-harness/internal/experience"
	"go-sre-harness/internal/projection/workview"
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
	var report experience.Report
	err := s.withSnapshot(ctx, func(snapshot *Store) error {
		var err error
		report, err = (experience.Source{Ledger: snapshot}).Report(ctx, q)
		return err
	})
	if err != nil {
		return experience.Report{}, err
	}
	return report, nil
}

func (s *Store) WithWorkView(ctx context.Context, read func(workview.Ledger) error) error {
	return s.withSnapshot(ctx, func(snapshot *Store) error { return read(snapshot) })
}

func (s *Store) withSnapshot(ctx context.Context, read func(*Store) error) error {
	opts := &sql.TxOptions{ReadOnly: true}
	if s.d == Postgres {
		opts.Isolation = sql.LevelRepeatableRead
	}
	tx, err := s.db.BeginTx(ctx, opts)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	snapshot := *s
	snapshot.snapshot = tx
	if err := read(&snapshot); err != nil {
		return err
	}
	return tx.Commit()
}
