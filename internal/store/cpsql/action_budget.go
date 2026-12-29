package cpsql

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/quota"
)

func actionBudgetKey(id, resource, scope string) string {
	return "dispatch:" + cpkit.MustHash([]string{id, resource, scope})
}

// Dispatch reservations live until the effect is settled, independent of worker leases.
var actionHoldUntil = time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC)

func (s *Store) reserveActionBudget(ctx context.Context, tx *sql.Tx, rec action.Record, claim *action.DispatchClaim, priority int) error {
	if claim == nil {
		if len(rec.Resources) != 0 {
			return fmt.Errorf("%w: resource quote required", action.ErrPrecondition)
		}
		return nil
	}
	needs, err := quota.Demands(claim.Resources)
	if err != nil || !slices.Equal(needs, rec.Resources) {
		return fmt.Errorf("%w: resource demand differs from approved plan", action.ErrPrecondition)
	}
	quotes := slices.Clone(claim.Resources)
	slices.SortFunc(quotes, func(a, b quota.Quote) int { return quota.CompareDemand(a.Demand, b.Demand) })
	for _, q := range quotes {
		if q.Cluster != "" {
			if err := s.reservePlacement(ctx, tx, rec, q, priority); err != nil {
				return err
			}
		}
		if err := s.reserveActionUnits(ctx, tx, rec, q); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) reserveActionUnits(ctx context.Context, tx *sql.Tx, rec action.Record, q quota.Quote) error {
	// For observed resources updated_at is the last verified effect watermark. A snapshot
	// taken before that release cannot safely replace its reservation.
	b, err := s.lockBudget(ctx, tx, rec.TenantID, q.Scope, q.Resource, -1, time.Unix(0, 0))
	if err != nil {
		return err
	}
	now := s.now()
	if age := now.Sub(q.ObservedAt); age < 0 || age > quota.MaxObservationAge {
		return fmt.Errorf("%w: stale %s observation", quota.ErrExhausted, q.Resource)
	}
	b.Capacity = q.Available
	if b.Free() < q.Units {
		return &quota.ExhaustedError{Budget: b, Units: q.Units}
	}
	res, err := tx.ExecContext(ctx, s.q(`UPDATE admission_budgets SET capacity=?,reserved=reserved+?,version=version+1
		WHERE tenant_id=? AND queue=? AND resource=? AND updated_at<?`), q.Available, q.Units, rec.TenantID, q.Scope, q.Resource, s.t(q.ObservedAt))
	if err != nil {
		return err
	}
	if count, err := res.RowsAffected(); err != nil {
		return err
	} else if count != 1 {
		return fmt.Errorf("%w: waiting for a newer %s observation", quota.ErrExhausted, q.Resource)
	}
	_, err = tx.ExecContext(ctx, s.q(`INSERT INTO admission_reservations (tenant_id,reservation_id,work_id,work_generation,
		idempotency_key,queue,resource,units,fence_token,owner,status,expires_at,created_at,updated_at)
		VALUES (?,?,?,?,?,?,?,?,1,?,'ACTIVE',?,?,?)`), rec.TenantID, cpkit.NewID(), rec.WorkID, rec.Generation,
		actionBudgetKey(rec.ID, q.Resource, q.Scope), q.Scope, q.Resource, q.Units, rec.ID, s.t(actionHoldUntil), s.t(now), s.t(now))
	return err
}

func (s *Store) releaseActionBudget(ctx context.Context, tx *sql.Tx, rec action.Record) error {
	for _, n := range rec.Resources {
		if n.InventoryEpoch > 0 {
			bound, err := s.hasCapacityBinding(ctx, tx, capacityKeys(rec, n), n.Units)
			if err != nil {
				return err
			}
			if bound {
				continue
			}
			if rec.State != action.StateFailed {
				return quota.ErrFenced
			}
		}
		if err := s.releaseActionUnits(ctx, tx, rec, n); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) releaseActionUnits(ctx context.Context, tx *sql.Tx, rec action.Record, n quota.Demand) error {
	if n.Cluster != "" {
		if err := s.releasePlacement(ctx, tx, rec, n); err != nil {
			return err
		}
	}
	now := s.now()
	res, err := tx.ExecContext(ctx, s.q(`UPDATE admission_budgets SET reserved=reserved-?,version=version+1,
			updated_at=CASE WHEN ? AND updated_at<? THEN ? ELSE updated_at END
			WHERE tenant_id=? AND queue=? AND resource=? AND reserved>=?`),
		n.Units, rec.State != action.StateFailed, s.t(now), s.t(now), rec.TenantID, n.Scope, n.Resource, n.Units)
	if err != nil {
		return err
	}
	if count, err := res.RowsAffected(); err != nil {
		return err
	} else if count != 1 {
		return quota.ErrFenced
	}
	res, err = tx.ExecContext(ctx, s.q(`UPDATE admission_reservations SET status='RELEASED',updated_at=?
			WHERE tenant_id=? AND idempotency_key=? AND owner=? AND resource=? AND queue=? AND units=? AND status='ACTIVE'`),
		s.t(now), rec.TenantID, actionBudgetKey(rec.ID, n.Resource, n.Scope), rec.ID, n.Resource, n.Scope, n.Units)
	if err != nil {
		return err
	}
	if count, err := res.RowsAffected(); err != nil {
		return err
	} else if count != 1 {
		return quota.ErrFenced
	}
	return nil
}
