package cpsql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/quota"
)

func confirmedRegression(r action.Record) bool {
	return r.RecommendCompensation && r.DispatchClass == action.ConfirmedApplied &&
		r.Inspect != nil && r.Inspect.Ready != nil && *r.Inspect.Ready &&
		r.Inspect.Applied != nil && *r.Inspect.Applied
}

type BudgetIncident struct {
	ActionID string    `json:"action_id"`
	WorkID   string    `json:"work_id"`
	State    string    `json:"state"`
	Since    time.Time `json:"since"`
}

func (s *Store) BudgetIncidents(ctx context.Context, tenant string, before time.Time) ([]BudgetIncident, error) {
	rows, err := s.db.QueryContext(ctx, s.q(`SELECT r.owner,r.work_id,COALESCE(a.state,'MISSING'),MIN(r.created_at)
 FROM admission_reservations r LEFT JOIN work_actions a ON a.tenant_id=r.tenant_id AND CAST(a.id AS TEXT)=r.owner AND a.work_id=r.work_id AND a.generation=r.work_generation
 WHERE r.tenant_id=? AND r.status='ACTIVE' AND r.resource IN (?,?,?) AND
 (a.id IS NULL OR a.state IN ('MANUAL_RECOVERY','EFFECT_UNKNOWN','FAILED','VERIFIED','DEGRADED','COMPENSATED') OR r.created_at<?)
 GROUP BY r.owner,r.work_id,a.state ORDER BY MIN(r.created_at),r.owner LIMIT 200`), tenant, quota.ResourceGPU, quota.ResourceHourlyCost, quota.ResourceTraffic, s.t(before))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []BudgetIncident
	for rows.Next() {
		var b BudgetIncident
		var since ts
		if err := rows.Scan(&b.ActionID, &b.WorkID, &b.State, &since); err != nil {
			return nil, err
		}
		b.Since = since.T
		out = append(out, b)
	}
	return out, rows.Err()
}

func (s *Store) ReconcileBudgets(ctx context.Context, now time.Time) (int, error) {
	if _, err := s.db.ExecContext(ctx, s.q("DELETE FROM capacity_waiters WHERE expires_at<=?"), s.t(now)); err != nil {
		return 0, err
	}
	rows, err := s.db.QueryContext(ctx, s.q(`SELECT a.tenant_id,a.id FROM admission_reservations r
 JOIN work_actions a ON a.tenant_id=r.tenant_id AND a.work_id=r.work_id AND a.generation=r.work_generation AND CAST(a.id AS TEXT)=r.owner
 WHERE r.status='ACTIVE' AND r.resource IN (?,?,?) AND a.state IN ('FAILED','VERIFIED','COMPENSATED','DEGRADED')
 GROUP BY a.tenant_id,a.id ORDER BY MIN(r.created_at),a.id LIMIT 100`), quota.ResourceGPU, quota.ResourceHourlyCost, quota.ResourceTraffic)
	if err != nil {
		return 0, err
	}
	var keys [][2]string
	for rows.Next() {
		var key [2]string
		if err := rows.Scan(&key[0], &key[1]); err != nil {
			rows.Close()
			return 0, err
		}
		keys = append(keys, key)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	fixed := 0
	var failures []error
	for _, k := range keys {
		repaired := false
		err = s.tx(ctx, func(tx *sql.Tx) error {
			repaired = false
			rec, err := scanRecord(tx.QueryRowContext(ctx, s.q("SELECT record, version FROM work_actions WHERE tenant_id=? AND id=?"+s.forUpdate()), k[0], k[1]))
			if err != nil {
				return err
			}
			if len(rec.Resources) == 0 || rec.TenantID != k[0] || rec.ID != k[1] {
				return quota.ErrFenced
			}
			switch rec.State {
			case action.StateFailed, action.StateVerified, action.StateCompensated:
			case action.StateDegraded:
				if !confirmedRegression(rec) {
					return quota.ErrFenced
				}
			default:
				return nil
			}
			var count int
			if err := tx.QueryRowContext(ctx, s.q(`SELECT count(*) FROM admission_reservations WHERE tenant_id=? AND owner=? AND work_id=? AND work_generation=? AND status='ACTIVE' AND resource IN (?,?,?)`), rec.TenantID, rec.ID, rec.WorkID, rec.Generation, quota.ResourceGPU, quota.ResourceHourlyCost, quota.ResourceTraffic).Scan(&count); err != nil {
				return err
			}
			if count == 0 {
				return nil
			}
			if count != len(rec.Resources) {
				return quota.ErrFenced
			}
			if err := s.releaseActionBudget(ctx, tx, rec); err != nil {
				return err
			}
			repaired = true
			return nil
		})
		if err != nil {
			failures = append(failures, fmt.Errorf("reconcile action %s: %w", k[1], err))
		} else if repaired {
			fixed++
		}
	}
	return fixed, errors.Join(failures...)
}
