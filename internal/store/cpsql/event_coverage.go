package cpsql

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"go-sre-harness/internal/eventing"
)

func (s *Store) CommitSourceCoverage(ctx context.Context, cp eventing.SourceCheckpoint, cursor string, window eventing.ClosedWindow) error {
	if cursor == "" || !validSourceCursor(cursor) {
		return eventing.ErrInvalidCheckpoint
	}
	return s.tx(ctx, func(tx *sql.Tx) error {
		now := s.now()
		if !window.ValidAt(now) {
			return fmt.Errorf("%w: invalid closed window", eventing.ErrInvalidReconcilePage)
		}
		res, err := tx.ExecContext(ctx, s.q(`UPDATE source_reconcile_checkpoints SET cursor=?, owner=NULL, lease_until=NULL,
			next_retry_at=NULL, last_error=NULL, updated_at=?
			WHERE tenant_id=? AND source=? AND owner=? AND fencing_token=? AND lease_until>?`),
			cursor, s.t(now), cp.TenantID, cp.Source, cp.Owner, cp.FencingToken, s.t(now))
		if err != nil {
			return err
		}
		if err := sourceLeaseResult(res); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, s.q(`INSERT INTO event_source_coverage (tenant_id,source,covered_from,covered_through,authority)
			VALUES (?,?,?,?,?)
			ON CONFLICT (tenant_id,source) DO UPDATE SET
				covered_from=CASE
					WHEN excluded.authority=event_source_coverage.authority
						AND excluded.covered_from<=event_source_coverage.covered_through
						AND event_source_coverage.covered_from<excluded.covered_from THEN event_source_coverage.covered_from
					ELSE excluded.covered_from END,
				covered_through=excluded.covered_through, authority=excluded.authority
			WHERE event_source_coverage.covered_through IS NULL
				OR event_source_coverage.authority<>excluded.authority
				OR event_source_coverage.covered_through<=excluded.covered_through`),
			cp.TenantID, cp.Source, s.t(window.From), s.t(window.Through), window.Authority)
		return err
	})
}

func (s *Store) CountEventWindow(ctx context.Context, q eventing.WindowQuery) (eventing.WindowCount, error) {
	var out eventing.WindowCount
	if q.TenantID == "" || q.EventType == "" || q.At.IsZero() || q.Window <= 0 || len(q.Sources) == 0 {
		return out, fmt.Errorf("cpsql: invalid event window query")
	}
	if err := eventing.ValidateWindowSources(q.Sources); err != nil {
		return out, err
	}
	options := &sql.TxOptions{ReadOnly: true}
	if s.d == Postgres {
		options.Isolation = sql.LevelRepeatableRead
	}
	tx, err := s.db.BeginTx(ctx, options)
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	sourceFilter := " AND source IN (" + placeholders(len(q.Sources)) + ")"
	start := q.At.Add(-q.Window)
	if q.Freshness > 0 {
		var covered int
		var first, through, invalidated ts
		filter := sourceFilter
		args := []any{q.TenantID, s.t(q.At)}
		if q.Authorities == nil {
			args = append(args, anys(q.Sources)...)
		} else {
			terms := make([]string, 0, len(q.Sources))
			for _, source := range q.Sources {
				if authority, ok := q.Authorities[source]; ok {
					terms = append(terms, "(source=? AND authority=?)")
					args = append(args, source, authority)
				}
			}
			if len(terms) == 0 {
				filter = " AND FALSE"
			} else {
				filter = " AND (" + strings.Join(terms, " OR ") + ")"
			}
		}
		err := tx.QueryRowContext(ctx, s.q(`SELECT count(*), max(covered_from), min(covered_through), max(invalidated_through)
			FROM event_source_coverage WHERE tenant_id=? AND covered_through<=?`+filter), args...).
			Scan(&covered, &first, &through, &invalidated)
		if err != nil {
			return out, err
		}
		if covered == len(q.Sources) && first.Valid && through.Valid &&
			(q.At.Equal(through.T) || q.AllowLag && q.At.Sub(through.T) <= q.Freshness) {
			candidate := through.T.Add(-q.Window)
			if !first.T.After(candidate) && (!invalidated.Valid || invalidated.T.Before(candidate)) {
				start = candidate
				out.Complete = true
				out.Window = eventing.ClosedWindow{From: start, Through: through.T}
			}
		}
	}
	query := `SELECT count(*) FROM event_inbox WHERE tenant_id=? AND event_type=?
		AND occurred_at>=? AND occurred_at<=?` + sourceFilter
	args := append([]any{q.TenantID, q.EventType, s.t(start), s.t(q.At)}, anys(q.Sources)...)
	if q.SubjectRef != "" {
		query += " AND subject_ref=?"
		args = append(args, q.SubjectRef)
	}
	if err := tx.QueryRowContext(ctx, s.q(query), args...).Scan(&out.Count); err != nil {
		return eventing.WindowCount{}, err
	}
	if err := tx.Commit(); err != nil {
		return eventing.WindowCount{}, err
	}
	return out, nil
}
