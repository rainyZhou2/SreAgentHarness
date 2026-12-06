package orchestration

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/work"
)

func recoverWorkRevocations(ctx context.Context, store *cpsql.Store, runs Runs, tenantID, workID string, generation, limit int) error {
	revocations, err := store.PendingWorkRevocations(ctx, tenantID, workID, generation, limit)
	if err != nil {
		return err
	}
	var failures []error
	for _, r := range revocations {
		if err := ctx.Err(); err != nil {
			return errors.Join(append(failures, err)...)
		}
		if err := recoverWorkRevocation(ctx, store, runs, r); err != nil {
			failures = append(failures, fmt.Errorf("recover Work %s generation %d: %w", r.WorkID, r.Generation, err))
			if err := store.DeferWorkRevocation(ctx, r); err != nil {
				failures = append(failures, err)
			}
		}
	}
	return errors.Join(failures...)
}

func recoverWorkRevocation(ctx context.Context, store *cpsql.Store, runs Runs, r cpsql.WorkRevocation) error {
	if err := store.CloseRevokedWork(ctx, r); err != nil {
		return err
	}
	links, err := store.ListRunLinks(ctx, r.TenantID, r.WorkID)
	if err != nil {
		return err
	}
	var failures []error
	for _, l := range links {
		if l.Role != work.RoleOwner || l.Generation > r.Generation {
			continue
		}
		switch l.Status {
		case "COMPLETED", "FAILED", "CANCELLED":
			continue
		}
		if runs == nil {
			return errors.New("Kernel cancellation unavailable")
		}
		cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := runs.CancelRun(cctx, r.TenantID, l.RunID, "work-recovery", "work authority revoked", "work-recover:"+l.RunID)
		cancel()
		if err != nil {
			failures = append(failures, fmt.Errorf("cancel Run %s: %w", l.RunID, err))
		}
	}
	if err := errors.Join(failures...); err != nil {
		return err
	}
	if err := store.ReleaseRevokedWorkReservations(ctx, r); err != nil {
		return err
	}
	return store.CompleteWorkRevocation(ctx, r)
}
