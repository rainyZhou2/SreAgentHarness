package cpsql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"go-sre-harness/internal/work"
)

// WorkRevocation withdraws authority through the generation recorded at cancellation.
type WorkRevocation struct {
	TenantID, WorkID, SourceWorkID string
	Generation                     int
}

// lockWorkAncestors locks from a Work already held by the caller towards the
// root. The immutable hierarchy determines the same order in every replica.
func lockWorkAncestors[R rowScanner](ctx context.Context, s *Store, query rowQuery[R], w work.Work) ([]work.Work, error) {
	lineage := []work.Work{w}
	seen := map[string]bool{w.ID: true}
	for w.ParentID != "" {
		if seen[w.ParentID] || len(lineage) >= work.MaxGraphNodes {
			return nil, fmt.Errorf("%w: invalid Work ancestry", work.ErrInvalid)
		}
		parent, err := lockWorkRow(ctx, s, query, w.TenantID, w.ParentID)
		if err != nil {
			return nil, err
		}
		lineage = append(lineage, parent)
		seen[parent.ID] = true
		w = parent
	}
	return lineage, nil
}

// checkWorkAuthority runs after every ancestor lock is acquired. An ancestor
// may have committed a cancellation while we waited for its lock.
func checkWorkAuthority[R rowScanner](ctx context.Context, s *Store, query rowQuery[R], lineage []work.Work, generation int) error {
	for i, w := range lineage {
		gen := w.Generation
		if i == 0 {
			gen = generation
		}
		if w.Status == work.StatusCancelled && (i != 0 || gen == w.Generation) {
			return fmt.Errorf("%w: Work authority was revoked by %s", work.ErrInvalid, w.ID)
		}
		revoked, err := workGenerationRevoked(ctx, s, query, w.TenantID, w.ID, gen)
		if err != nil {
			return err
		}
		if revoked {
			return fmt.Errorf("%w: Work %s generation %d was revoked", work.ErrInvalid, w.ID, gen)
		}
	}
	return nil
}

func workGenerationRevoked[R rowScanner](ctx context.Context, s *Store, query rowQuery[R], tenantID, workID string, generation int) (bool, error) {
	var one int
	err := query(ctx, s.q(`SELECT 1 FROM work_revocations WHERE tenant_id=? AND work_id=? AND generation>=? LIMIT 1`),
		tenantID, workID, generation).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

func (s *Store) WorkGenerationRevoked(ctx context.Context, tenantID, workID string, generation int) (bool, error) {
	return workGenerationRevoked(ctx, s, s.db.QueryRowContext, tenantID, workID, generation)
}

// revokeWorkTree runs with the source row locked. Child creation and
// generation changes take that same lock through their ancestry. The
// descendant snapshot uses MVCC reads so it never locks a child after a parent.
func (s *Store) revokeWorkTree(ctx context.Context, tx *sql.Tx, source work.Work, now time.Time) error {
	_, err := tx.ExecContext(ctx, s.q(`WITH RECURSIVE targets(id, generation) AS (
        SELECT id, generation FROM agent_works WHERE tenant_id=? AND id=?
        UNION
        SELECT w.id, w.generation FROM agent_works w JOIN targets t ON w.parent_work_id=t.id WHERE w.tenant_id=?
    )
    INSERT INTO work_revocations (tenant_id, work_id, generation, source_work_id, source_generation, created_at, next_attempt_at)
    SELECT ?, id, generation, ?, ?, ?, ? FROM targets WHERE TRUE
    ON CONFLICT DO NOTHING`), source.TenantID, source.ID, source.TenantID, source.TenantID, source.ID, source.Generation, s.t(now), s.t(now))
	return err
}

// PendingWorkRevocations lists due cleanup, optionally for one cancellation.
func (s *Store) PendingWorkRevocations(ctx context.Context, tenantID, workID string, generation, limit int) ([]WorkRevocation, error) {
	query := `SELECT tenant_id, work_id, generation, source_work_id FROM work_revocations
        WHERE completed_at IS NULL AND next_attempt_at<=?`
	args := []any{s.t(s.now())}
	if workID != "" {
		query += ` AND tenant_id=? AND ((source_work_id=? AND source_generation=?) OR (work_id=? AND generation=?))`
		args = append(args, tenantID, workID, generation, workID, generation)
	}
	query += ` ORDER BY next_attempt_at, created_at, tenant_id, work_id, generation LIMIT ?`
	args = append(args, limit)
	rows, err := s.db.QueryContext(ctx, s.q(query), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []WorkRevocation
	for rows.Next() {
		var r WorkRevocation
		if err := rows.Scan(&r.TenantID, &r.WorkID, &r.Generation, &r.SourceWorkID); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// CloseRevokedWork only closes the recorded generation. The original
// cancellation already recorded the generations of every descendant.
func (s *Store) CloseRevokedWork(ctx context.Context, r WorkRevocation) error {
	w, err := s.GetWork(ctx, r.TenantID, r.WorkID)
	if err != nil {
		return err
	}
	if w.Generation != r.Generation || w.Status.Terminal() {
		return nil
	}
	reason := "ancestor Work " + r.SourceWorkID + " was cancelled"
	cancelled := work.StatusCancelled
	_, _, err = s.applyWork(ctx, work.Mutation{TenantID: r.TenantID, WorkID: r.WorkID, ExpectedVersion: w.Version,
		ActorType: "system", ActorID: "work-recovery", Status: &cancelled, Reason: &reason}, false, nil)
	return err
}

func (s *Store) DeferWorkRevocation(ctx context.Context, r WorkRevocation) error {
	_, err := s.db.ExecContext(ctx, s.q(`UPDATE work_revocations SET next_attempt_at=?
        WHERE tenant_id=? AND work_id=? AND generation=? AND completed_at IS NULL`),
		s.t(s.now().Add(5*time.Second)), r.TenantID, r.WorkID, r.Generation)
	return err
}

func (s *Store) CompleteWorkRevocation(ctx context.Context, r WorkRevocation) error {
	now := s.now()
	return s.tx(ctx, func(tx *sql.Tx) error {
		w, err := s.lockWork(ctx, tx, r.TenantID, r.WorkID)
		if err != nil {
			return err
		}
		res, err := tx.ExecContext(ctx, s.q(`UPDATE work_revocations SET completed_at=?
            WHERE tenant_id=? AND work_id=? AND generation=? AND completed_at IS NULL`),
			s.t(now), r.TenantID, r.WorkID, r.Generation)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil || n == 0 || w.Generation != r.Generation || w.Status != work.StatusCancelled {
			return err
		}
		return s.completeChild(ctx, tx, r.TenantID, r.WorkID, w.Version, now)
	})
}
