package localstore

import (
	"context"
	"database/sql"
	"errors"

	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/security"
)

type CommitGuard interface {
	CheckCommit(context.Context, *sql.Tx, domain.Lease, string, security.ApprovalVerifier) error
}

func (s *Store) SetCommitGuard(guard CommitGuard) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if guard == nil || s.commitGuard != nil {
		return errors.New("a local security guard must be installed exactly once")
	}
	s.commitGuard = guard
	return nil
}

func (s *Store) CommitGuardEnabled() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.commitGuard != nil
}

func (s *Store) VerifyApproval(ctx context.Context, request security.Request, required int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return (lockedApprovalReader{store: s}).VerifyApproval(ctx, request, required)
}

// Commit already holds the store mutex and the only SQLite connection.
type lockedApprovalReader struct {
	store *Store
	step  string
}

func (reader lockedApprovalReader) VerifyApproval(ctx context.Context, r security.Request, required int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s := reader.store
	intent, ok := s.intents[r.ActionID]
	if !ok || intent.InputHash != r.InputHash || intent.ToolName != r.Attributes["tool_name"] ||
		intent.ToolVersion != r.Attributes["tool_version"] || intent.Target != r.ResourceRef || string(intent.RiskClass) != r.Risk {
		return &security.Error{Code: security.ApprovalRequired, Message: "approval does not match the action intent"}
	}
	for _, a := range s.approvals {
		if a.TenantID != r.TenantID || a.RunID != r.RunID || a.IntentID != r.ActionID || s.intentStep[a.StepID] != r.ActionID ||
			(reader.step != "" && a.StepID != reader.step) || a.Request.Status != "CONSUMED" || a.Request.RequiredApprovals < required ||
			a.Request.ActionHash != intent.ActionHash {
			continue
		}
		for _, g := range s.grants {
			// Local grants record the step so retries share the original consumption.
			if g.ApprovalID == a.Request.ID && g.ActionHash == intent.ActionHash && g.UsedCount >= 1 &&
				g.ConsumedByAttempt == a.StepID && g.ExpiresAt.After(now()) {
				return nil
			}
		}
	}
	return &security.Error{Code: security.ApprovalRequired, Message: "a valid consumed approval grant is required"}
}
