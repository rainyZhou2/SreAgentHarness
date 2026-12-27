package cpsql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/work"
)

// validateActionDispatch locks the owning Work before the action row. A
// cancellation or replan and a new dispatch intent therefore have one database
// ordering. This lock is held only for the ledger write, never for remote I/O.
func (s *Store) validateActionDispatch(ctx context.Context, tx *sql.Tx, w work.Work, rec action.Record) (bool, error) {
	if w.Status != work.StatusActive {
		return false, fmt.Errorf("%w: Work is %s, not ACTIVE", action.ErrPrecondition, w.Status)
	}
	if rec.Generation != w.Generation {
		return false, fmt.Errorf("%w: action generation %d differs from Work generation %d", action.ErrPrecondition, rec.Generation, w.Generation)
	}
	if s.RequireActionAuthorization && rec.StageID != "" {
		if stage, ok := w.CurrentStage(); !ok || stage.ID != rec.StageID {
			return false, fmt.Errorf("%w: the action no longer belongs to the active Work stage", action.ErrPrecondition)
		}
	}
	lineage, err := lockWorkAncestors(ctx, s, tx.QueryRowContext, w)
	if err != nil {
		return false, err
	}
	if err := checkWorkAuthority(ctx, s, tx.QueryRowContext, lineage, rec.Generation); err != nil {
		if errors.Is(err, work.ErrInvalid) {
			return false, fmt.Errorf("%w: %w", action.ErrPrecondition, err)
		}
		return false, err
	}
	preauthorized := true
	if rec.Risk.HasSideEffects() {
		for _, owner := range lineage {
			if owner.NeedsAssignment(s.now()) || owner.IsImprovement() && (rec.Risk == domain.RiskR2 || rec.Risk == domain.RiskR3) && !owner.MachineSuccess() {
				return false, fmt.Errorf("%w: improvement requires assignment and verifiable acceptance", action.ErrPrecondition)
			}
			preauthorized = preauthorized && owner.Goal.Constraints.ProductionWrites == work.WritesPreauthorized
			if owner.Goal.Constraints.ProductionWrites == work.WritesForbidden {
				return false, fmt.Errorf("%w: Work %s forbids production writes", action.ErrPrecondition, owner.ID)
			}
			if s.RequireActionAuthorization && len(owner.Goal.SubjectRefs) > 0 && !slices.ContainsFunc(owner.Goal.SubjectRefs, func(ref string) bool {
				return cpkit.RefMatches(ref, rec.TargetRef) || cpkit.RefMatches(ref, rec.LockKey())
			}) {
				return false, fmt.Errorf("%w: action target is outside Work %s scope", action.ErrPrecondition, owner.ID)
			}
		}
	}
	return preauthorized, nil
}
