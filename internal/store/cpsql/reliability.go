package cpsql

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/impact"
	"go-sre-harness/internal/reliability"
	"go-sre-harness/internal/work"
)

// PutServiceWindow records immutable hourly evidence. A lost response can be
// retried without transferring ownership of the original measurement.
func (s *Store) PutServiceWindow(ctx context.Context, tenant, actor string, w reliability.Window) (bool, error) {
	if tenant == "" || actor == "" {
		return false, work.ErrInvalid
	}
	now := s.now()
	if err := w.Validate(now); err != nil {
		return false, err
	}
	w.Start = w.Start.UTC()
	hash, err := cpkit.Hash(w)
	if err != nil {
		return false, err
	}
	res, err := s.db.ExecContext(ctx, s.q(`INSERT INTO service_windows
 (tenant_id,service_ref,start_at,payload,content_hash,recorded_by,recorded_at)
 VALUES(?,?,?,?,?,?,?) ON CONFLICT (tenant_id,service_ref,start_at) DO NOTHING`), tenant, w.Service, s.t(w.Start), js(w), hash, actor, s.t(now))
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil || n == 1 {
		return n == 1, err
	}
	var prev string
	if err := s.db.QueryRowContext(ctx, s.q(`SELECT content_hash FROM service_windows WHERE tenant_id=? AND service_ref=? AND start_at=?`), tenant, w.Service, s.t(w.Start)).Scan(&prev); err != nil {
		return false, err
	}
	if prev != hash {
		return false, work.ErrIdempotencyConflict
	}
	return false, nil
}

func (s *Store) serviceWindows(ctx context.Context, tenant string, p reliability.Period) ([]reliability.Window, error) {
	rows, err := s.reader().QueryContext(ctx, s.q(`SELECT payload FROM service_windows
 WHERE tenant_id=? AND service_ref=? AND start_at>=? AND start_at<? ORDER BY start_at`), tenant, p.Service, s.t(p.From), s.t(p.Until))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var windows []reliability.Window
	for rows.Next() {
		var body jb
		if err := rows.Scan(&body); err != nil {
			return nil, err
		}
		var w reliability.Window
		if err := json.Unmarshal(body, &w); err != nil {
			return nil, err
		}
		windows = append(windows, w)
	}
	return windows, rows.Err()
}

func (s *Store) ServiceReliability(ctx context.Context, tenant string, p reliability.Period, visible func(string) bool) (reliability.Report, error) {
	if tenant == "" || visible == nil || !visible(p.Service) {
		return reliability.Report{}, work.ErrInvalid
	}
	if err := p.Validate(s.now()); err != nil {
		return reliability.Report{}, err
	}
	var windows []reliability.Window
	var changes []impact.Change
	err := s.withSnapshot(ctx, func(view *Store) error {
		var err error
		windows, err = view.serviceWindows(ctx, tenant, p)
		if err != nil {
			return err
		}
		const maxChanges = 500
		changes, err = view.changesFor(ctx, tenant, []string{p.Service}, p.From, p.Until.Add(-time.Microsecond), maxChanges+1, impact.CategoryRelease)
		if err != nil {
			return err
		}
		if len(changes) > maxChanges {
			return work.ErrLimit
		}
		return nil
	})
	if err != nil {
		return reliability.Report{}, err
	}
	changes = slices.DeleteFunc(changes, func(c impact.Change) bool {
		for _, ref := range c.AffectedSubjects {
			if !visible(ref) {
				return true
			}
		}
		return false
	})
	return reliability.Summarize(p, windows, changes)
}
