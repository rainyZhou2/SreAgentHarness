package cpsql

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"go-sre-harness/internal/evidenceplan"
	"go-sre-harness/internal/experience"
	"go-sre-harness/internal/projection/workview"
	"go-sre-harness/internal/work"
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

func (s *Store) IncidentDetail(ctx context.Context, tenant, id string, at time.Time, details bool) (work.Work, experience.Detail, error) {
	var root work.Work
	var result experience.Detail
	err := s.withSnapshot(ctx, func(snapshot *Store) error {
		var err error
		root, err = snapshot.GetWork(ctx, tenant, id)
		if err != nil {
			return err
		}
		result, err = (experience.Source{Ledger: snapshot}).Read(ctx, root, at, details)
		return err
	})
	if err != nil {
		return work.Work{}, experience.Detail{}, err
	}
	return root, result, nil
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

// IncidentCauseTarget reads the idempotency record, Work and immutable links at
// one version. A concurrent commit is then resolved by the command's write CAS.
func (s *Store) IncidentCauseTarget(ctx context.Context, tenant, id, key, requestHash string) (work.Work, []work.SubjectLink, bool, error) {
	var target work.Work
	var subjects []work.SubjectLink
	var replay bool
	err := s.withSnapshot(ctx, func(snapshot *Store) error {
		prev, hash, ok, err := snapshot.CommandResult(ctx, tenant, id, key)
		if err != nil {
			return err
		}
		if ok {
			if hash != requestHash {
				return work.ErrIdempotencyConflict
			}
			target, replay = prev, true
			return nil
		}
		target, err = snapshot.GetWork(ctx, tenant, id)
		if err != nil {
			return err
		}
		subjects, err = snapshot.ListSubjects(ctx, tenant, id)
		return err
	})
	if err != nil {
		return work.Work{}, nil, false, err
	}
	return target, subjects, replay, nil
}

func (s *Store) LatestEvidencePlan(ctx context.Context, tenant, id string) (*evidenceplan.RecordedPlan, error) {
	var raw jb
	err := s.reader().QueryRowContext(ctx, s.q(`SELECT payload FROM work_events
 WHERE tenant_id=? AND work_id=? AND type=? ORDER BY event_seq DESC LIMIT 1`), tenant, id, evidenceplan.EventPlanned).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var event evidenceplan.RecordedPlan
	if err := json.Unmarshal(raw, &event); err != nil {
		return nil, err
	}
	return &event, nil
}
