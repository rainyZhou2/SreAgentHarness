package cpsql

import (
	"context"
	"database/sql"

	"go-sre-harness/internal/eventing"
)

// CompleteIgnored commits side-effect-free decisions only when no event
// watch needs matching. One stale claim rolls back the entire group.
func (s *Store) CompleteIgnored(ctx context.Context, claims []eventing.Record, decisions []eventing.Decision) (bool, error) {
	if len(claims) < 2 || len(claims) > eventing.MaxBatch || len(decisions) != len(claims) {
		return false, eventing.ErrInvalid
	}
	first, d := claims[0], decisions[0]
	if first.LeaseOwner == "" || d.Decision != "no_rule" || d.At.IsZero() {
		return false, eventing.ErrInvalid
	}
	for i, r := range claims {
		item := decisions[i]
		if r.Envelope.TenantID != d.TenantID || r.LeaseOwner != first.LeaseOwner || r.LeaseEpoch < 1 || r.State != eventing.StateNew && r.State != eventing.StateFailed ||
			item.TenantID != d.TenantID || item.InboxID != r.InboxID || item.Decision != d.Decision || !item.At.Equal(d.At) ||
			item.Basis != "none" || len(item.Candidates) > 0 || item.GroupKey != "" || r.RoutingVersion != eventing.UnmatchedVersion || r.CanonicalDigest == "" ||
			item.WorkID != "" || item.RuleName != "" || item.RuleVersion != "" || item.Alert != nil || item.Storm != nil || len(item.Wakes) > 0 {
			return false, eventing.ErrInvalid
		}
	}
	var done bool
	err := s.tx(ctx, func(tx *sql.Tx) error {
		done = false
		scoped := *s
		scoped.snapshot = tx
		watches, err := scoped.ActiveEventWatches(ctx, d.TenantID, 1)
		if err != nil || len(watches) != 0 {
			return err
		}
		if err := s.finishBatch(ctx, tx, claims, decisions, eventing.StateIgnored, leasedBatch); err != nil {
			return err
		}
		done = true
		return nil
	})
	return done && err == nil, err
}
