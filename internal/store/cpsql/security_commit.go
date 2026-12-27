package cpsql

import (
	"context"
	"database/sql"
	"errors"

	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/security"
)

type SQLiteCommitGuard struct {
	Store   *Store
	Service *security.Service
}

func (g SQLiteCommitGuard) CheckCommit(ctx context.Context, tx *sql.Tx, lease domain.Lease, id string, approvals security.ApprovalVerifier) error {
	if g.Store == nil || g.Store.d != SQLite || tx == nil || g.Service == nil {
		return &security.Error{Code: security.PolicyUnavailable, Message: "local security commit guard is not configured"}
	}
	if id == "" || lease.Intent == nil {
		return &security.Error{Code: security.InvalidRequest, Message: "side-effect commit requires an action decision"}
	}
	var request, decision []byte
	err := tx.QueryRowContext(ctx, `SELECT request_json,decision_json FROM security_decision_audit WHERE tenant_id=? AND decision_id=?`, lease.TenantID, id).Scan(&request, &decision)
	if errors.Is(err, sql.ErrNoRows) {
		return &security.Error{Code: security.InvalidRequest, Message: "security decision audit was not found"}
	}
	if err != nil {
		return &security.Error{Code: security.PolicyUnavailable, Message: "security decision audit is unavailable", Err: err}
	}
	return g.Service.RecheckCommit(ctx, lease, id, request, decision, approvals, commitRevocationReader{g.Store, tx})
}

type commitRevocationReader struct {
	store *Store
	tx    *sql.Tx
}

func (r commitRevocationReader) Stamps(ctx context.Context, req security.Request) ([]security.RevocationStamp, error) {
	stamps, _, err := r.store.lockRevocations(ctx, r.tx, req, nil, r.store.now())
	return stamps, err
}
