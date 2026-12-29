package cpsql

import (
	"context"
	"database/sql"
	"fmt"

	"go-sre-harness/internal/action"
)

func (s *Store) dispatchPermit(ctx context.Context, tx *sql.Tx, r action.Record) (*action.DispatchPermit, error) {
	if s.d != Postgres {
		return nil, nil
	}
	if _, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock_shared('dispatch_epochs'::regclass::oid::bigint)"); err != nil {
		return nil, err
	}
	var p action.DispatchPermit
	var enabled bool
	err := tx.QueryRowContext(ctx, `SELECT region,epoch,expires_at,build_sha,evidence_digest,
     NOT frozen AND region=$1 AND (region='' OR (
        expires_at>clock_timestamp() AND expires_at<=clock_timestamp()+interval '5 minutes'
        AND checkpoint_at BETWEEN clock_timestamp()-interval '5 minutes' AND clock_timestamp()
        AND build_sha=$2 AND ($3=ANY(target_uids)) IS TRUE))
     FROM dispatch_epochs WHERE singleton`, s.DispatchRegion, s.DispatchBuild, r.TargetUID).Scan(&p.Region, &p.Epoch, &p.ExpiresAt, &p.BuildSHA, &p.EvidenceDigest, &enabled)
	if err != nil {
		return nil, err
	}
	if !enabled || p.Region != "" && (r.TargetUID == "" || r.TargetVersion == "") {
		return nil, fmt.Errorf("%w: dispatch authority unavailable", action.ErrPrecondition)
	}
	return &p, nil
}

func (s *Store) CheckSend(ctx context.Context, r action.Record, authority *action.WorkAuthority) error {
	if s.d != Postgres && authority == nil {
		return nil
	}
	return s.tx(ctx, func(tx *sql.Tx) error {
		w, err := s.lockWork(ctx, tx, r.TenantID, r.WorkID)
		if err != nil {
			return err
		}
		if _, err = s.validateActionDispatch(ctx, tx, w, r); err != nil {
			return err
		}
		if authority != nil {
			if err = checkWorkLease(ctx, s, tx.QueryRowContext, w, authority.LeaseOwner, authority.LeaseEpoch); err != nil {
				return err
			}
		}
		var active bool
		if err = tx.QueryRowContext(ctx, s.q("SELECT state='DISPATCHED' AND version=? AND effect_key=? FROM work_actions WHERE tenant_id=? AND id=?"), r.Version, r.EffectKey, r.TenantID, r.ID).Scan(&active); err != nil {
			return err
		}
		if !active {
			return action.ErrVersionConflict
		}
		if s.d != Postgres {
			return nil
		}
		current, err := s.dispatchPermit(ctx, tx, r)
		if err != nil {
			return err
		}
		if r.Permit == nil || current.Epoch != r.Permit.Epoch || current.Region != r.Permit.Region {
			return fmt.Errorf("%w: stale dispatch epoch", action.ErrPrecondition)
		}
		return nil
	})
}
